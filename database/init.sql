-- =============================================================
-- WhaleSeeker – database initialisation
-- PostgreSQL 16
-- =============================================================

-- ---------------------------------------------------------------
-- 1. assets – tracked trading pairs / instruments
-- ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS assets (
    id          SERIAL PRIMARY KEY,
    symbol      VARCHAR(20)  NOT NULL UNIQUE,   -- e.g. "BTCUSDT"
    base        VARCHAR(10)  NOT NULL,           -- e.g. "BTC"
    quote       VARCHAR(10)  NOT NULL,           -- e.g. "USDT"
    is_active   BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------
-- 2. transactions – whale-level individual trades
-- ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    id              BIGSERIAL    PRIMARY KEY,
    asset_id        INTEGER      NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    trade_id        BIGINT       NOT NULL,           -- Binance aggTrade tradeId
    price           NUMERIC(20, 8) NOT NULL,
    quantity        NUMERIC(20, 8) NOT NULL,
    volume_usd      NUMERIC(24, 4) NOT NULL,         -- price * quantity
    side            CHAR(1)      NOT NULL CHECK (side IN ('B', 'S')),  -- Buy / Sell
    event_time      TIMESTAMPTZ  NOT NULL,
    trade_time      TIMESTAMPTZ  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (asset_id, trade_id)
);

CREATE INDEX IF NOT EXISTS idx_transactions_event_time  ON transactions (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_transactions_trade_time  ON transactions (trade_time DESC);
CREATE INDEX IF NOT EXISTS idx_transactions_asset_id    ON transactions (asset_id);
CREATE INDEX IF NOT EXISTS idx_transactions_volume_usd  ON transactions (volume_usd DESC);

-- ---------------------------------------------------------------
-- 3. candles_1m – OHLCV 1-minute candles (aggregated locally)
-- ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS candles_1m (
    id          BIGSERIAL    PRIMARY KEY,
    asset_id    INTEGER      NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    open_time   TIMESTAMPTZ  NOT NULL,             -- candle start (truncated to minute)
    open        NUMERIC(20, 8) NOT NULL,
    high        NUMERIC(20, 8) NOT NULL,
    low         NUMERIC(20, 8) NOT NULL,
    close       NUMERIC(20, 8) NOT NULL,
    volume      NUMERIC(24, 8) NOT NULL,           -- base-asset volume
    volume_usd  NUMERIC(28, 4) NOT NULL,           -- quote volume in USD
    trade_count INTEGER      NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (asset_id, open_time)
);

CREATE INDEX IF NOT EXISTS idx_candles_1m_open_time  ON candles_1m (open_time DESC);
CREATE INDEX IF NOT EXISTS idx_candles_1m_asset_id   ON candles_1m (asset_id);

-- ---------------------------------------------------------------
-- 4. Seed default asset
-- ---------------------------------------------------------------
INSERT INTO assets (symbol, base, quote)
VALUES ('BTCUSDT', 'BTC', 'USDT')
ON CONFLICT (symbol) DO NOTHING;
