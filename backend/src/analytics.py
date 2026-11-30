"""
analytics.py
=============
Analytický modul – Volume & Sentiment.

Poskytuje:
 • get_volume_moving_average()  – klouzavý průměr objemu za zvolené okno
 • get_buy_sell_ratio()         – poměr nákupů / prodejů (count i volume)

Všechny výpočty probíhají na straně PostgreSQL (window funkce)
pro maximální výkon i na velkých datasetech.
"""

import logging
from datetime import datetime, timezone

import psycopg2.extensions

from db import get_conn

log = logging.getLogger("whale.analytics")


# ──────────────────────────────────────────────────────────────────────────────
# 1. Klouzavý průměr objemu (Volume Moving Average)
# ──────────────────────────────────────────────────────────────────────────────

VOLUME_MA_SQL = """
WITH buckets AS (
    SELECT
        date_trunc('minute', event_time)
            - (EXTRACT(MINUTE FROM date_trunc('minute', event_time))::int %% %(bucket)s) * INTERVAL '1 minute'
            AS bucket,
        SUM(volume_usd)   AS raw_volume_usd,
        COUNT(*)           AS trade_count
    FROM transactions t
    JOIN assets a ON a.id = t.asset_id
    WHERE a.symbol  = %(symbol)s
      AND t.event_time >= %(from_time)s
      AND t.event_time <  %(to_time)s
    GROUP BY bucket
    ORDER BY bucket
)
SELECT
    bucket,
    raw_volume_usd,
    AVG(raw_volume_usd) OVER (
        ORDER BY bucket
        ROWS BETWEEN %(window_rows)s PRECEDING AND CURRENT ROW
    ) AS ma_volume_usd,
    trade_count
FROM buckets
ORDER BY bucket;
"""


def get_volume_moving_average(
    symbol: str,
    from_time: datetime,
    to_time: datetime,
    bucket_minutes: int = 5,
    window_minutes: int = 60,
) -> list[dict]:
    """
    Spočítá klouzavý průměr objemu v USD.

    Args:
        symbol:         Měnový pár (např. "BTCUSDT")
        from_time:      Začátek časového rozsahu
        to_time:        Konec časového rozsahu
        bucket_minutes: Granularita bucketů v minutách (default 5)
        window_minutes: Délka okna MA v minutách (default 60)

    Returns:
        Seznam diktů {bucket, raw_volume_usd, ma_volume_usd, trade_count}
    """
    # Kolik bucketů tvoří jedno okno MA
    window_rows = max((window_minutes // bucket_minutes) - 1, 0)

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(VOLUME_MA_SQL, {
                "symbol":      symbol.upper(),
                "from_time":   from_time,
                "to_time":     to_time,
                "bucket":      bucket_minutes,
                "window_rows": window_rows,
            })
            rows = cur.fetchall()

    return [
        {
            "bucket":         row[0],
            "raw_volume_usd": float(row[1]),
            "ma_volume_usd":  float(row[2]),
            "trade_count":    row[3],
        }
        for row in rows
    ]


# ──────────────────────────────────────────────────────────────────────────────
# 2. Buy / Sell Ratio
# ──────────────────────────────────────────────────────────────────────────────

BUY_SELL_SQL = """
SELECT
    date_trunc('minute', event_time)
        - (EXTRACT(MINUTE FROM date_trunc('minute', event_time))::int %% %(bucket)s) * INTERVAL '1 minute'
        AS bucket,
    COUNT(*) FILTER (WHERE side = 'B')           AS buy_count,
    COUNT(*) FILTER (WHERE side = 'S')           AS sell_count,
    COALESCE(SUM(volume_usd) FILTER (WHERE side = 'B'), 0) AS buy_volume_usd,
    COALESCE(SUM(volume_usd) FILTER (WHERE side = 'S'), 0) AS sell_volume_usd
FROM transactions t
JOIN assets a ON a.id = t.asset_id
WHERE a.symbol  = %(symbol)s
  AND t.event_time >= %(from_time)s
  AND t.event_time <  %(to_time)s
GROUP BY bucket
ORDER BY bucket;
"""


def get_buy_sell_ratio(
    symbol: str,
    from_time: datetime,
    to_time: datetime,
    bucket_minutes: int = 5,
) -> list[dict]:
    """
    Spočítá poměr Buy / Sell (počet transakcí a objem) po časových bucketech.

    Args:
        symbol:         Měnový pár (např. "BTCUSDT")
        from_time:      Začátek časového rozsahu
        to_time:        Konec časového rozsahu
        bucket_minutes: Granularita bucketů v minutách (default 5)

    Returns:
        Seznam diktů s buy/sell statistikami a ratiem.
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(BUY_SELL_SQL, {
                "symbol":    symbol.upper(),
                "from_time": from_time,
                "to_time":   to_time,
                "bucket":    bucket_minutes,
            })
            rows = cur.fetchall()

    results = []
    for row in rows:
        buy_c, sell_c = row[1], row[2]
        buy_v, sell_v = float(row[3]), float(row[4])
        results.append({
            "bucket":         row[0],
            "buy_count":      buy_c,
            "sell_count":     sell_c,
            "buy_volume_usd": buy_v,
            "sell_volume_usd": sell_v,
            "ratio_count":    round(buy_c / sell_c, 4) if sell_c > 0 else None,
            "ratio_volume":   round(buy_v / sell_v, 4) if sell_v > 0 else None,
        })
    return results
