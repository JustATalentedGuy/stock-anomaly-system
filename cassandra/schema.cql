-- -----------------------------------------------
-- Keyspace: replication factor 3 across 3 nodes
-- -----------------------------------------------
CREATE KEYSPACE IF NOT EXISTS stock_data
WITH replication = {
  'class': 'SimpleStrategy',
  'replication_factor': 3
};

-- -----------------------------------------------
-- stock_ticks: windowed OHLCV aggregates
--
-- PRIMARY KEY: (symbol) is the partition key
-- timestamp is the clustering key (descending) so
-- "latest ticks for a symbol" queries are O(1)
-- -----------------------------------------------
CREATE TABLE IF NOT EXISTS stock_data.stock_ticks (
    symbol          TEXT,
    timestamp       TIMESTAMP,

    -- Price fields
    price           DOUBLE,    -- avg mid_price in window
    max_price       DOUBLE,
    min_price       DOUBLE,
    std_dev         DOUBLE,
    price_drop_pct  DOUBLE,    -- intra-window drawdown %

    -- Volume & liquidity
    volume          BIGINT,
    tick_count      BIGINT,
    avg_spread      DOUBLE,
    spread_bps      DOUBLE,

    -- Market microstructure
    buy_ratio       DOUBLE,    -- fraction of buy-side ticks
    sell_pressure   DOUBLE,    -- 1 - buy_ratio

    -- Derived features
    z_score         DOUBLE,    -- min_price z-score in window
    market_state    TEXT,

    PRIMARY KEY (symbol, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC);

-- -----------------------------------------------
-- stock_alerts: anomaly events
--
-- Same partitioning strategy. alert_type is stored
-- as a column so downstream can filter by type.
-- -----------------------------------------------
CREATE TABLE IF NOT EXISTS stock_data.stock_alerts (
    symbol          TEXT,
    timestamp       TIMESTAMP,
    alert_type      TEXT,      -- PRICE_CRASH | SPREAD_SPIKE | SELL_PRESSURE_SURGE
    value           DOUBLE,    -- price_drop_pct (primary alert metric)
    z_score         DOUBLE,
    spread_bps      DOUBLE,
    sell_pressure   DOUBLE,
    total_volume    BIGINT,
    market_state    TEXT,

    PRIMARY KEY (symbol, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC);
