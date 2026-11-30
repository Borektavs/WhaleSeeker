"""
ingestion_service.py
====================
Trvalý Binance WebSocket klient pro zachytávání „whale" transakcí.

• Udržuje trvalé spojení na Binance aggTrade stream (s automatickým
  znovupřipojením při výpadku).
• Filtruje pouze obchody s objemem ≥ 25 000 USD.
• Ukládá vyfiltrované transakce do PostgreSQL (tabulka transactions).
• Publikuje whale eventy do interního WebSocket hubu (ws_hub)
  pro real-time přeposílání na webové klienty.

Konfigurace (environment proměnné nebo konstanty níže):
    DB_HOST      – hostname PostgreSQL         (výchozí: localhost)
    DB_PORT      – port PostgreSQL             (výchozí: 5433)
    DB_NAME      – název databáze              (výchozí: whale_db)
    DB_USER      – uživatel                    (výchozí: whale_user)
    DB_PASSWORD  – heslo                       (výchozí: whale_password)
    SYMBOL       – Binance symbol malými písmeny (výchozí: btcusdt)
    MIN_USD      – minimální objem v USD        (výchozí: 25000)
    HUB_ENABLED  – zapnout publikaci do WS hubu (výchozí: true)

Spuštění:
    pip install websockets psycopg2-binary
    python ingestion_service.py
"""

import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import websockets
from websockets.exceptions import ConnectionClosed

# ──────────────────────────────────────────────────────────────────────────────
# Konfigurace
# ──────────────────────────────────────────────────────────────────────────────
DB_HOST     = os.getenv("DB_HOST",     "localhost")
DB_PORT     = int(os.getenv("DB_PORT", "5433"))
DB_NAME     = os.getenv("DB_NAME",     "whale_db")
DB_USER     = os.getenv("DB_USER",     "whale_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "whale_password")

SYMBOL      = os.getenv("SYMBOL",  "btcusdt")           # malá písmena pro WS URL
MIN_USD     = float(os.getenv("MIN_USD", "25000"))       # filtr: ≥ 25 000 USD
HUB_ENABLED = os.getenv("HUB_ENABLED", "true").lower() in ("1", "true", "yes")

RECONNECT_DELAY_S   = 5      # základní čekání před znovupřipojením (seconds)
RECONNECT_MAX_DELAY = 60     # maximální čekání
PING_INTERVAL       = 20
PING_TIMEOUT        = 30

WS_URL = f"wss://stream.binance.com:9443/ws/{SYMBOL}@aggTrade"

# ──────────────────────────────────────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("ingestion")

# ──────────────────────────────────────────────────────────────────────────────
# WebSocket hub (volitelný – pro real-time přeposílání na klienty)
# ──────────────────────────────────────────────────────────────────────────────
_hub = None
if HUB_ENABLED:
    try:
        from ws_hub import hub as _hub
        log.info("WebSocket hub povolen – whale eventy budou publikovány klientům.")
    except ImportError:
        log.warning("ws_hub modul nenalezen – hub vypnut.")
        _hub = None

# ──────────────────────────────────────────────────────────────────────────────
# Databázová vrstva
# ──────────────────────────────────────────────────────────────────────────────

def get_db_connection() -> psycopg2.extensions.connection:
    """Vytvoří a vrátí nové připojení k PostgreSQL."""
    conn = psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=10,
    )
    conn.autocommit = False
    return conn


def get_or_create_asset_id(conn, symbol: str) -> int:
    """Vrátí id záznamu v tabulce assets pro daný symbol (case-insensitive)."""
    sym = symbol.upper()
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM assets WHERE symbol = %s", (sym,))
        row = cur.fetchone()
        if row:
            return row[0]
        # Jednoduchý fallback – předpokládáme quote=USDT, jinak doplňte logiku
        base  = sym[:-4] if sym.endswith("USDT") else sym
        quote = "USDT"
        cur.execute(
            "INSERT INTO assets (symbol, base, quote) VALUES (%s, %s, %s) RETURNING id",
            (sym, base, quote),
        )
        asset_id = cur.fetchone()[0]
        conn.commit()
        log.info("Přidán nový asset: %s (id=%d)", sym, asset_id)
        return asset_id


INSERT_SQL = """
INSERT INTO transactions
    (asset_id, trade_id, price, quantity, volume_usd, side, event_time, trade_time)
VALUES
    (%(asset_id)s, %(trade_id)s, %(price)s, %(quantity)s, %(volume_usd)s,
     %(side)s, %(event_time)s, %(trade_time)s)
ON CONFLICT (asset_id, trade_id) DO NOTHING;
"""


def save_trade(conn, asset_id: int, msg: dict) -> bool:
    """
    Uloží jednu transakci do databáze.
    Vrátí True při úspěšném insertu, False při duplicitě nebo chybě.
    """
    price    = float(msg["p"])
    quantity = float(msg["q"])
    volume   = price * quantity
    side     = "S" if msg["m"] else "B"   # m=True → maker=buyer → taker=seller

    event_time = datetime.fromtimestamp(msg["E"] / 1000, tz=timezone.utc)
    trade_time = datetime.fromtimestamp(msg["T"] / 1000, tz=timezone.utc)

    params = {
        "asset_id":   asset_id,
        "trade_id":   msg["a"],
        "price":      price,
        "quantity":   quantity,
        "volume_usd": volume,
        "side":       side,
        "event_time": event_time,
        "trade_time": trade_time,
    }
    try:
        with conn.cursor() as cur:
            cur.execute(INSERT_SQL, params)
            inserted = cur.rowcount
        conn.commit()
        return inserted > 0
    except psycopg2.Error as exc:
        conn.rollback()
        log.error("DB chyba při ukládání trade_id=%s: %s", msg.get("a"), exc)
        return False


# ──────────────────────────────────────────────────────────────────────────────
# WebSocket smyčka
# ──────────────────────────────────────────────────────────────────────────────

async def listen(stop_event: asyncio.Event) -> None:
    """
    Hlavní smyčka – připojuje se na Binance, příjímá zprávy a filtruje whales.
    Automaticky se znovupřipojí při výpadku.
    """
    delay = RECONNECT_DELAY_S
    conn: psycopg2.extensions.connection | None = None

    # Inicializace DB připojení
    while not stop_event.is_set():
        try:
            conn = get_db_connection()
            log.info("Připojeno k PostgreSQL (%s:%d/%s)", DB_HOST, DB_PORT, DB_NAME)
            break
        except psycopg2.OperationalError as exc:
            log.warning("Nelze se připojit k DB: %s – zkouším za %ds", exc, delay)
            await asyncio.sleep(delay)

    if conn is None:
        log.error("Nepodařilo se připojit k databázi. Ukončuji.")
        return

    asset_id = get_or_create_asset_id(conn, SYMBOL)

    # Statistiky
    stats = {"received": 0, "whales": 0, "saved": 0, "start": time.monotonic()}

    log.info(
        "Spouštím ingestion pro %s | filtr ≥ %.0f USD | URL: %s",
        SYMBOL.upper(), MIN_USD, WS_URL,
    )

    while not stop_event.is_set():
        try:
            async with websockets.connect(
                WS_URL,
                ping_interval=PING_INTERVAL,
                ping_timeout=PING_TIMEOUT,
            ) as ws:
                log.info("WebSocket připojen.")
                delay = RECONNECT_DELAY_S  # reset delay po úspěšném připojení

                async for raw in ws:
                    if stop_event.is_set():
                        break

                    msg = json.loads(raw)
                    stats["received"] += 1

                    price    = float(msg["p"])
                    quantity = float(msg["q"])
                    volume   = price * quantity

                    # ── Filtr whales ──────────────────────────────────────
                    if volume < MIN_USD:
                        continue

                    stats["whales"] += 1
                    side_label = "SELL" if msg["m"] else "BUY "

                    log.info(
                        "🐋 WHALE %s  %.2f USD  price=%.2f  qty=%.6f  trade_id=%s",
                        side_label, volume, price, quantity, msg["a"],
                    )

                    # ── Publikace do WebSocket hubu ───────────────────────
                    if _hub is not None:
                        event_time = datetime.fromtimestamp(msg["E"] / 1000, tz=timezone.utc)
                        trade_time = datetime.fromtimestamp(msg["T"] / 1000, tz=timezone.utc)
                        await _hub.publish({
                            "type":       "whale_trade",
                            "symbol":     SYMBOL.upper(),
                            "trade_id":   msg["a"],
                            "price":      price,
                            "quantity":   quantity,
                            "volume_usd": volume,
                            "side":       "S" if msg["m"] else "B",
                            "event_time": event_time.isoformat(),
                            "trade_time": trade_time.isoformat(),
                        })

                    # ── Uložení do DB ─────────────────────────────────────
                    # Pokud DB spojení vypadlo, pokus o obnovu
                    if conn.closed:
                        try:
                            conn = get_db_connection()
                            asset_id = get_or_create_asset_id(conn, SYMBOL)
                        except psycopg2.OperationalError as exc:
                            log.error("DB reconnect selhal: %s", exc)
                            continue

                    if save_trade(conn, asset_id, msg):
                        stats["saved"] += 1

                    # ── Průběžné statistiky každých 1 000 zpráv ───────────
                    if stats["received"] % 1000 == 0:
                        elapsed = time.monotonic() - stats["start"]
                        log.info(
                            "Statistiky – přijato=%d  whales=%d  uloženo=%d  čas=%.0fs",
                            stats["received"], stats["whales"], stats["saved"], elapsed,
                        )

        except ConnectionClosed as exc:
            log.warning("WebSocket odpojen: %s – znovupřipojení za %ds", exc, delay)
        except OSError as exc:
            log.warning("Síťová chyba: %s – znovupřipojení za %ds", exc, delay)

        if not stop_event.is_set():
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX_DELAY)  # exponenciální backoff

    # Cleanup
    if conn and not conn.closed:
        conn.close()
    log.info(
        "Ingestion ukončen. Celkem přijato=%d  whales=%d  uloženo=%d",
        stats["received"], stats["whales"], stats["saved"],
    )


# ──────────────────────────────────────────────────────────────────────────────
# Vstupní bod
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    stop_event = asyncio.Event()

    def _shutdown(signum, frame):  # noqa: ANN001
        log.info("Přijat signál %s – zastavuji ...", signal.Signals(signum).name)
        loop.call_soon_threadsafe(stop_event.set)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _shutdown)
        except (OSError, ValueError):
            pass  # Windows nemusí podporovat SIGTERM

    try:
        loop.run_until_complete(listen(stop_event))
    finally:
        loop.close()


if __name__ == "__main__":
    main()
