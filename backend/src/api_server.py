"""
api_server.py
=============
FastAPI REST API + WebSocket hub pro WhaleSeeker.

Endpointy:
  GET  /api/transactions         – stránkovaný výpis transakcí (filtr: symbol, čas)
  GET  /api/transactions/stats   – souhrnné statistiky za časové okno
  GET  /api/analytics/volume-ma  – klouzavý průměr objemu
  GET  /api/analytics/buy-sell   – Buy/Sell poměr po bucketech
  WS   /ws/whales                – real-time stream whale transakcí

Spuštění:
  pip install -r requirements.txt
  uvicorn api_server:app --host 0.0.0.0 --port 8000 --reload
"""

import asyncio
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from db import get_conn, close_pool
from ws_hub import hub
from models import (
    TransactionOut,
    TransactionPage,
    TransactionStats,
    VolumeMAResult,
    VolumeMAPoint,
    BuySellRatioResult,
    BuySellRatioPoint,
)
from analytics import get_volume_moving_average, get_buy_sell_ratio

# ──────────────────────────────────────────────────────────────────────────────
# App init
# ──────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("whale.api")

app = FastAPI(
    title="WhaleSeeker API",
    version="0.2.0",
    description="REST API & real-time WebSocket hub pro sledování whale transakcí.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("shutdown")
def _shutdown():
    close_pool()


# ──────────────────────────────────────────────────────────────────────────────
# Pomocné funkce
# ──────────────────────────────────────────────────────────────────────────────

def _default_from() -> datetime:
    """Výchozí 'from' – 24 hodin zpátky."""
    return datetime.now(timezone.utc) - timedelta(hours=24)


def _default_to() -> datetime:
    """Výchozí 'to' – teď."""
    return datetime.now(timezone.utc)


# ══════════════════════════════════════════════════════════════════════════════
# 1. TRANSACTIONS
# ══════════════════════════════════════════════════════════════════════════════

TRANSACTIONS_SQL = """
SELECT
    t.id, a.symbol, t.trade_id, t.price, t.quantity,
    t.volume_usd, t.side, t.event_time, t.trade_time, t.created_at
FROM transactions t
JOIN assets a ON a.id = t.asset_id
WHERE a.symbol = %(symbol)s
  AND t.event_time >= %(from_time)s
  AND t.event_time <  %(to_time)s
ORDER BY t.event_time DESC
LIMIT %(limit)s OFFSET %(offset)s;
"""

TRANSACTIONS_COUNT_SQL = """
SELECT COUNT(*)
FROM transactions t
JOIN assets a ON a.id = t.asset_id
WHERE a.symbol = %(symbol)s
  AND t.event_time >= %(from_time)s
  AND t.event_time <  %(to_time)s;
"""


@app.get("/api/transactions", response_model=TransactionPage, tags=["Transactions"])
def list_transactions(
    symbol: str = Query("BTCUSDT", description="Měnový pár"),
    from_time: Optional[datetime] = Query(None, alias="from", description="Začátek (ISO 8601)"),
    to_time: Optional[datetime] = Query(None, alias="to", description="Konec (ISO 8601)"),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Stránkovaný výpis whale transakcí filtrovaný podle symbolu a času."""
    ft = from_time or _default_from()
    tt = to_time or _default_to()
    params = {
        "symbol":    symbol.upper(),
        "from_time": ft,
        "to_time":   tt,
        "limit":     limit,
        "offset":    offset,
    }

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(TRANSACTIONS_COUNT_SQL, params)
            total = cur.fetchone()[0]

            cur.execute(TRANSACTIONS_SQL, params)
            rows = cur.fetchall()

    items = [
        TransactionOut(
            id=r[0], symbol=r[1], trade_id=r[2],
            price=float(r[3]), quantity=float(r[4]),
            volume_usd=float(r[5]), side=r[6].strip(),
            event_time=r[7], trade_time=r[8], created_at=r[9],
        )
        for r in rows
    ]
    return TransactionPage(total=total, limit=limit, offset=offset, items=items)


# ──────────────────────────────────────────────────────────────────────────────
# 1b. Transaction Stats
# ──────────────────────────────────────────────────────────────────────────────

STATS_SQL = """
SELECT
    COUNT(*)                                        AS total_count,
    COUNT(*) FILTER (WHERE t.side = 'B')            AS buy_count,
    COUNT(*) FILTER (WHERE t.side = 'S')            AS sell_count,
    COALESCE(SUM(t.volume_usd), 0)                  AS total_volume,
    COALESCE(AVG(t.volume_usd), 0)                  AS avg_volume,
    COALESCE(MAX(t.volume_usd), 0)                  AS max_volume,
    COALESCE(MIN(t.volume_usd), 0)                  AS min_volume
FROM transactions t
JOIN assets a ON a.id = t.asset_id
WHERE a.symbol = %(symbol)s
  AND t.event_time >= %(from_time)s
  AND t.event_time <  %(to_time)s;
"""


@app.get("/api/transactions/stats", response_model=TransactionStats, tags=["Transactions"])
def transaction_stats(
    symbol: str = Query("BTCUSDT"),
    from_time: Optional[datetime] = Query(None, alias="from"),
    to_time: Optional[datetime] = Query(None, alias="to"),
):
    """Souhrnné statistiky transakcí za zadaný časový rozsah a měnový pár."""
    ft = from_time or _default_from()
    tt = to_time or _default_to()

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(STATS_SQL, {
                "symbol":    symbol.upper(),
                "from_time": ft,
                "to_time":   tt,
            })
            r = cur.fetchone()

    return TransactionStats(
        symbol=symbol.upper(),
        from_time=ft,
        to_time=tt,
        total_count=r[0],
        buy_count=r[1],
        sell_count=r[2],
        total_volume_usd=float(r[3]),
        avg_volume_usd=float(r[4]),
        max_volume_usd=float(r[5]),
        min_volume_usd=float(r[6]),
    )


# ══════════════════════════════════════════════════════════════════════════════
# 2. ANALYTICS
# ══════════════════════════════════════════════════════════════════════════════

@app.get("/api/analytics/volume-ma", response_model=VolumeMAResult, tags=["Analytics"])
def volume_moving_average(
    symbol: str = Query("BTCUSDT"),
    from_time: Optional[datetime] = Query(None, alias="from"),
    to_time: Optional[datetime] = Query(None, alias="to"),
    bucket_minutes: int = Query(5, ge=1, le=1440, description="Granularita bucketů (minuty)"),
    window_minutes: int = Query(60, ge=1, le=14400, description="Délka MA okna (minuty)"),
):
    """Klouzavý průměr objemu v USD po časových bucketech."""
    ft = from_time or _default_from()
    tt = to_time or _default_to()

    points_raw = get_volume_moving_average(
        symbol=symbol,
        from_time=ft,
        to_time=tt,
        bucket_minutes=bucket_minutes,
        window_minutes=window_minutes,
    )

    return VolumeMAResult(
        symbol=symbol.upper(),
        window_minutes=window_minutes,
        bucket_minutes=bucket_minutes,
        points=[VolumeMAPoint(**p) for p in points_raw],
    )


@app.get("/api/analytics/buy-sell", response_model=BuySellRatioResult, tags=["Analytics"])
def buy_sell_ratio(
    symbol: str = Query("BTCUSDT"),
    from_time: Optional[datetime] = Query(None, alias="from"),
    to_time: Optional[datetime] = Query(None, alias="to"),
    bucket_minutes: int = Query(5, ge=1, le=1440, description="Granularita bucketů (minuty)"),
):
    """Poměr Buy/Sell (počet i objem) po časových bucketech."""
    ft = from_time or _default_from()
    tt = to_time or _default_to()

    points_raw = get_buy_sell_ratio(
        symbol=symbol,
        from_time=ft,
        to_time=tt,
        bucket_minutes=bucket_minutes,
    )

    return BuySellRatioResult(
        symbol=symbol.upper(),
        bucket_minutes=bucket_minutes,
        points=[BuySellRatioPoint(**p) for p in points_raw],
    )


# ══════════════════════════════════════════════════════════════════════════════
# 3. WEBSOCKET HUB  –  /ws/whales
# ══════════════════════════════════════════════════════════════════════════════

@app.websocket("/ws/whales")
async def ws_whales(websocket: WebSocket):
    """
    Real-time WebSocket kanál pro whale transakce.

    Klient se připojí a automaticky dostává JSON zprávy s nově detekovanými
    whale obchody, jak je ingestion service publikuje do interního hubu.
    """
    await websocket.accept()
    client_id, queue = await hub.subscribe()
    log.info("WS klient %d připojen (celkem %d)", client_id, hub.client_count)

    try:
        while True:
            # Čekáme na zprávu z hubu
            payload = await queue.get()
            await websocket.send_text(payload)
    except WebSocketDisconnect:
        log.info("WS klient %d odpojen", client_id)
    except Exception as exc:
        log.warning("WS klient %d chyba: %s", client_id, exc)
    finally:
        await hub.unsubscribe(client_id)


@app.get("/api/ws/status", tags=["WebSocket"])
def ws_status():
    """Vrátí aktuální počet připojených WebSocket klientů."""
    return {"connected_clients": hub.client_count}
