"""
test_api.py
===========
Testovací skript pro ověření všech API endpointů a WebSocket hubu.

Spuštění:
    # Nejdříve spustit API server:
    #   cd backend/src && uvicorn api_server:app --port 8000
    # Pak spustit testy:
    python test_api.py
"""

import asyncio
import json
import sys
import urllib.request
import urllib.error

API_BASE = "http://localhost:8000"
WS_URL   = "ws://localhost:8000/ws/whales"


def test_endpoint(method: str, path: str, expected_keys: list[str]) -> bool:
    """Otestuje REST endpoint a ověří přítomnost klíčů v odpovědi."""
    url = f"{API_BASE}{path}"
    print(f"\n{'─' * 60}")
    print(f"TEST: {method} {path}")
    try:
        req = urllib.request.Request(url, method=method)
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read())
            status = resp.status

        print(f"  Status: {status}")
        print(f"  Response keys: {list(data.keys()) if isinstance(data, dict) else type(data).__name__}")

        # Ověření klíčů
        if isinstance(data, dict):
            missing = [k for k in expected_keys if k not in data]
            if missing:
                print(f"  ❌ FAIL – chybí klíče: {missing}")
                return False

        print(f"  ✅ OK")

        # Stručný výpis obsahu
        if isinstance(data, dict):
            for k in expected_keys[:5]:
                val = data[k]
                if isinstance(val, list):
                    print(f"    {k}: [{len(val)} položek]")
                else:
                    print(f"    {k}: {val}")
        return True

    except urllib.error.HTTPError as e:
        print(f"  ❌ FAIL – HTTP {e.code}: {e.reason}")
        return False
    except Exception as e:
        print(f"  ❌ FAIL – {e}")
        return False


async def test_websocket(timeout: float = 5.0) -> bool:
    """Otestuje WebSocket připojení (jen connect/disconnect, nepotřebuje data)."""
    print(f"\n{'─' * 60}")
    print(f"TEST: WebSocket {WS_URL}")
    try:
        import websockets
        async with websockets.connect(WS_URL) as ws:
            print(f"  Připojeno k WebSocket hubu.")
            # Čekáme krátce – pokud přijde whale event, vypíšeme
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=timeout)
                data = json.loads(msg)
                print(f"  Přijat event: {data.get('type', '?')} | "
                      f"vol={data.get('volume_usd', '?')} USD")
            except asyncio.TimeoutError:
                print(f"  Žádný event za {timeout}s (OK – záleží na tržní aktivitě)")
            print(f"  ✅ OK – WebSocket hub funguje")
            return True
    except ImportError:
        print(f"  ⚠  websockets není nainstalován – test přeskočen")
        return True
    except Exception as e:
        print(f"  ❌ FAIL – {e}")
        return False


def main():
    print("=" * 60)
    print("WhaleSeeker API – Integrační testy")
    print("=" * 60)

    results = []

    # 1. Transaction list
    results.append(test_endpoint("GET", "/api/transactions?symbol=BTCUSDT&limit=5",
                                 ["total", "limit", "offset", "items"]))

    # 2. Transaction stats
    results.append(test_endpoint("GET", "/api/transactions/stats?symbol=BTCUSDT",
                                 ["symbol", "total_count", "buy_count", "sell_count",
                                  "total_volume_usd", "avg_volume_usd"]))

    # 3. Volume MA
    results.append(test_endpoint("GET", "/api/analytics/volume-ma?symbol=BTCUSDT&bucket_minutes=5&window_minutes=30",
                                 ["symbol", "window_minutes", "bucket_minutes", "points"]))

    # 4. Buy/Sell ratio
    results.append(test_endpoint("GET", "/api/analytics/buy-sell?symbol=BTCUSDT&bucket_minutes=5",
                                 ["symbol", "bucket_minutes", "points"]))

    # 5. WS status
    results.append(test_endpoint("GET", "/api/ws/status",
                                 ["connected_clients"]))

    # 6. WebSocket hub
    results.append(asyncio.run(test_websocket(timeout=3.0)))

    # Souhrn
    passed = sum(results)
    total  = len(results)
    print(f"\n{'=' * 60}")
    print(f"VÝSLEDEK: {passed}/{total} testů prošlo")
    print("=" * 60)

    sys.exit(0 if passed == total else 1)


if __name__ == "__main__":
    main()
