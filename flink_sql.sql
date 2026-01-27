
CREATE OR REPLACE TABLE crypto_prices (
    symbol VARCHAR,
    name VARCHAR,
    price_usd DECIMAL(18,8),
    percent_change_24h DECIMAL(10,2),
    provider VARCHAR,
    provider_timestamp BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(provider_timestamp, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'crypto-prices',
    'properties.bootstrap.servers' = 'redpanda-1:29092,redpanda-2:29093',
    'properties.group.id' = 'crypto-group',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json'
);
