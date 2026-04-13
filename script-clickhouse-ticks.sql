CREATE DATABASE IF NOT EXISTS geonera;

CREATE TABLE IF NOT EXISTS geonera.instruments
(
    `name` Enum8(
        'XAUUSD' = 1, 'AUDJPY' = 2, 'CHFJPY' = 3, 'CADJPY' = 4,
        'GBPJPY' = 5, 'EURJPY' = 6, 'NZDJPY' = 7, 'USDJPY' = 8,
        'GBPUSD' = 9, 'EURUSD' = 10, 'USDCHF' = 11, 'USDCAD' = 12,
        'AUDUSD' = 13, 'NZDUSD' = 14, 'EURGBP' = 15, 'EURNZD' = 16
    ) CODEC(ZSTD(3)),
    `description` String CODEC(ZSTD(22)),
    `asset_class` Enum8('Forex' = 1, 'Commodity' = 2) CODEC(ZSTD(22)),
    `is_active` Bool DEFAULT true CODEC(ZSTD(22)),
    `divider` UInt8 CODEC(ZSTD(3))
)
ENGINE = TinyLog();

INSERT INTO geonera.instruments (name, description, asset_class, is_active, divider) VALUES
    ('XAUUSD', 'Gold vs US Dollar', 'Commodity', true, 3),
    ('AUDJPY', 'Australian Dollar vs Japanese Yen', 'Forex', true, 3),
    ('CHFJPY', 'Swiss Franc vs Japanese Yen', 'Forex', true, 3),
    ('CADJPY', 'Canadian Dollar vs Japanese Yen', 'Forex', true, 3),
    ('GBPJPY', 'British Pound vs Japanese Yen', 'Forex', true, 3),
    ('EURJPY', 'Euro vs Japanese Yen', 'Forex', true, 3),
    ('NZDJPY', 'New Zealand Dollar vs Japanese Yen', 'Forex', true, 3),
    ('USDJPY', 'US Dollar vs Japanese Yen', 'Forex', true, 3),
    ('GBPUSD', 'British Pound vs US Dollar', 'Forex', true, 5),
    ('EURUSD', 'Euro vs US Dollar', 'Forex', true, 5),
    ('USDCHF', 'US Dollar vs Swiss Franc', 'Forex', true, 5),
    ('USDCAD', 'US Dollar vs Canadian Dollar', 'Forex', true, 5),
    ('AUDUSD', 'Australian Dollar vs US Dollar', 'Forex', true, 5),
    ('NZDUSD', 'New Zealand Dollar vs US Dollar', 'Forex', true, 5),
    ('EURGBP', 'Euro vs British Pound', 'Forex', true, 5),
    ('EURNZD', 'Euro vs New Zealand Dollar', 'Forex', true, 5);

CREATE TABLE IF NOT EXISTS geonera.ticks
(
    `timestamp`    DateTime64(6, 'UTC') CODEC(Delta(8), ZSTD(3)),
    `instrument`   Enum8(
        'XAUUSD' = 1, 'AUDJPY' = 2, 'CHFJPY' = 3, 'CADJPY' = 4,
        'GBPJPY' = 5, 'EURJPY' = 6, 'NZDJPY' = 7, 'USDJPY' = 8,
        'GBPUSD' = 9, 'EURUSD' = 10, 'USDCHF' = 11, 'USDCAD' = 12,
        'AUDUSD' = 13, 'NZDUSD' = 14, 'EURGBP' = 15, 'EURNZD' = 16
    ) CODEC(ZSTD(3)),
    `bid`          Decimal32(5) CODEC(Delta(8), ZSTD),
    `ask`          Decimal32(5) CODEC(Delta(8), ZSTD),
    `bid_volume`   UInt32 DEFAULT 0 CODEC(Delta, ZSTD),
    `ask_volume`   UInt32 DEFAULT 0 CODEC(Delta, ZSTD),
    `version`      DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(3))
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (instrument, timestamp)
PRIMARY KEY (instrument, timestamp);

CREATE TABLE IF NOT EXISTS geonera.ticks_status
(
    `instrument`     Enum8(
        'XAUUSD' = 1, 'AUDJPY' = 2, 'CHFJPY' = 3, 'CADJPY' = 4,
        'GBPJPY' = 5, 'EURJPY' = 6, 'NZDJPY' = 7, 'USDJPY' = 8,
        'GBPUSD' = 9, 'EURUSD' = 10, 'USDCHF' = 11, 'USDCAD' = 12,
        'AUDUSD' = 13, 'NZDUSD' = 14, 'EURGBP' = 15, 'EURNZD' = 16
    ) CODEC(ZSTD(3)),
    `hour_timestamp` DateTime('UTC') CODEC(Delta, ZSTD(3)),
    `status`         Enum8('pending' = 1, 'completed' = 2) CODEC(LZ4),
    `file_name`      LowCardinality(String) CODEC(ZSTD(22)),
    `tick_count`     UInt32 DEFAULT 0 CODEC(Delta, ZSTD),
    `last_updated`   DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta(8), ZSTD(3))
)
ENGINE = ReplacingMergeTree(last_updated)
PARTITION BY toYear(hour_timestamp)
ORDER BY (instrument, hour_timestamp)
PRIMARY KEY (instrument, hour_timestamp);

