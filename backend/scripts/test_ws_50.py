"""
test_ws_50.py
=============
Testovací skript – připojí se na Binance aggTrade WebSocket pro BTCUSDT,
přijme prvních 50 zpráv, spočítá celkový objem v USD a ověří, že spojení
nebylo přerušeno.

Spuštění:
    pip install websockets
    python test_ws_50.py
"""

import asyncio
import json
import time
import websockets

# ──────────────────────────────────────────────────────────────
BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"
TARGET_MESSAGES = 50
# ──────────────────────────────────────────────────────────────


async def collect_trades() -> None:
    print(f"Připojuji se na: {BINANCE_WS_URL}")
    print(f"Čekám na {TARGET_MESSAGES} zpráv ...\n")

    total_volume_usd: float = 0.0
    received: int = 0
    disconnections: int = 0
    start_ts = time.monotonic()

    try:
        async with websockets.connect(
            BINANCE_WS_URL,
            ping_interval=20,
            ping_timeout=30,
        ) as ws:
            async for raw in ws:
                msg = json.loads(raw)

                # aggTrade fields: p = price, q = quantity, m = is_buyer_maker
                price    = float(msg["p"])
                quantity = float(msg["q"])
                volume   = price * quantity
                side     = "SELL" if msg["m"] else "BUY "

                total_volume_usd += volume
                received += 1

                print(
                    f"[{received:>2}/{TARGET_MESSAGES}] "
                    f"{side}  price={price:>12,.2f} USD  "
                    f"qty={quantity:>12,.6f}  "
                    f"vol={volume:>14,.2f} USD"
                )

                if received >= TARGET_MESSAGES:
                    break

    except websockets.exceptions.ConnectionClosed as exc:
        disconnections += 1
        print(f"\n⚠  Spojení přerušeno: {exc}")

    elapsed = time.monotonic() - start_ts

    # ── Výsledky ──────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("VÝSLEDKY TESTU")
    print("=" * 60)
    print(f"  Přijato zpráv     : {received} / {TARGET_MESSAGES}")
    print(f"  Celkový objem     : {total_volume_usd:>20,.2f} USD")
    print(f"  Průměrný objem    : {total_volume_usd / max(received, 1):>20,.2f} USD / trade")
    print(f"  Výpadky spojení   : {disconnections}")
    print(f"  Čas běhu          : {elapsed:.2f} s")
    print("=" * 60)

    # ── Aserce ────────────────────────────────────────────────
    assert received == TARGET_MESSAGES, (
        f"FAIL – přijato pouze {received} zpráv místo {TARGET_MESSAGES}"
    )
    assert disconnections == 0, (
        f"FAIL – spojení bylo přerušeno {disconnections}×"
    )
    assert total_volume_usd > 0, "FAIL – celkový objem je nulový"

    print("\n✅  Všechny testy prošly.")


if __name__ == "__main__":
    asyncio.run(collect_trades())
