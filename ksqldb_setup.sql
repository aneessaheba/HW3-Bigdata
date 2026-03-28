-- =============================================================
-- HW3 - Part 4: Real-time Fraud Detection with ksqlDB
-- Run these statements inside the ksqlDB CLI:
--   docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
-- =============================================================

-- 1. Set offset to read from the beginning (useful for testing)
SET 'auto.offset.reset' = 'earliest';


-- =============================================================
-- STEP 1: Create the base transactions stream
-- Reads raw JSON messages from the Kafka topic produced by
-- transaction_producer.py
-- =============================================================
CREATE STREAM IF NOT EXISTS transactions (
    card_number       VARCHAR,
    amount            DOUBLE,
    timestamp         VARCHAR,
    location          STRUCT<
                          city    VARCHAR,
                          state   VARCHAR,
                          country VARCHAR,
                          zip     VARCHAR
                      >,
    merchant          VARCHAR,
    merchant_category VARCHAR,
    currency          VARCHAR,
    device_type       VARCHAR,
    is_international  BOOLEAN,
    card_type         VARCHAR
) WITH (
    KAFKA_TOPIC    = 'credit_card_transactions',
    VALUE_FORMAT   = 'JSON',
    PARTITIONS     = 1
);


-- =============================================================
-- STEP 2: Define fraud detection rules as a derived stream
-- Fraud criteria applied:
--   Rule 1 – Amount > $500 (high-value transaction threshold)
--   Rule 2 – International transaction (is_international = true)
--   Rule 3 – High-risk merchant category
--   Rule 4 – Non-USD currency on a domestic card
--   Rule 5 – ATM transaction exceeding $300
-- Each matching transaction gets a FRAUD_REASON label.
-- =============================================================
CREATE STREAM IF NOT EXISTS flagged_transactions
    WITH (
        KAFKA_TOPIC  = 'flagged_transactions',
        VALUE_FORMAT = 'JSON',
        PARTITIONS   = 1
    ) AS
SELECT
    card_number,
    amount,
    timestamp,
    CAST(location->city  AS VARCHAR) AS city,
    CAST(location->state AS VARCHAR) AS state,
    location->country                AS country,
    merchant,
    merchant_category,
    currency,
    device_type,
    is_international,
    card_type,
    CASE
        WHEN amount > 500
             AND merchant_category IN (
                 'Cryptocurrency Exchange',
                 'Online Gambling',
                 'Wire Transfer Service',
                 'Pawn Shop',
                 'Money Order Service'
             )
             THEN 'HIGH_AMOUNT_HIGH_RISK_MERCHANT'
        WHEN amount > 500
             AND is_international = true
             THEN 'HIGH_AMOUNT_INTERNATIONAL'
        WHEN is_international = true
             AND currency != 'USD'
             THEN 'INTERNATIONAL_FOREIGN_CURRENCY'
        WHEN device_type = 'ATM'
             AND amount > 300
             THEN 'LARGE_ATM_WITHDRAWAL'
        WHEN amount > 500
             THEN 'EXCEEDS_AMOUNT_THRESHOLD'
        ELSE 'SUSPICIOUS_PATTERN'
    END AS fraud_reason
FROM transactions
WHERE
    -- Rule 1: high-value transaction
    amount > 500
    OR
    -- Rule 2: international + non-USD
    (is_international = true AND currency != 'USD')
    OR
    -- Rule 3: high-risk merchant regardless of amount
    merchant_category IN (
        'Cryptocurrency Exchange',
        'Online Gambling',
        'Wire Transfer Service',
        'Pawn Shop',
        'Money Order Service'
    )
    OR
    -- Rule 4: large ATM withdrawal
    (device_type = 'ATM' AND amount > 300)
EMIT CHANGES;


-- =============================================================
-- STEP 3: Aggregation – per-card transaction counts in a
-- 5-minute tumbling window to detect rapid-fire card usage
-- =============================================================
CREATE TABLE IF NOT EXISTS card_activity_window
    WITH (
        KAFKA_TOPIC  = 'card_activity_window',
        VALUE_FORMAT = 'JSON'
    ) AS
SELECT
    card_number,
    COUNT(*)   AS txn_count,
    SUM(amount) AS total_amount,
    MIN(amount) AS min_amount,
    MAX(amount) AS max_amount
FROM transactions
    WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY card_number
EMIT CHANGES;


-- =============================================================
-- STEP 4: High-frequency cards – cards with >3 transactions
-- in a 5-minute window (potential card testing / account takeover)
-- =============================================================
CREATE TABLE IF NOT EXISTS high_frequency_cards
    WITH (
        KAFKA_TOPIC  = 'high_frequency_cards',
        VALUE_FORMAT = 'JSON'
    ) AS
SELECT
    card_number,
    COUNT(*)    AS txn_count,
    SUM(amount) AS total_amount
FROM transactions
    WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY card_number
HAVING COUNT(*) > 3
EMIT CHANGES;


-- =============================================================
-- VERIFICATION QUERIES (run interactively in the CLI)
-- =============================================================

-- Show all streams and tables
-- SHOW STREAMS;
-- SHOW TABLES;

-- Tail live fraudulent transactions
-- SELECT * FROM flagged_transactions EMIT CHANGES LIMIT 20;

-- Tail high-frequency card activity
-- SELECT * FROM high_frequency_cards EMIT CHANGES LIMIT 10;

-- Describe a stream schema
-- DESCRIBE transactions;
-- DESCRIBE flagged_transactions;
