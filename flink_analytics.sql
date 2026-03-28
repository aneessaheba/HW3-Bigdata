-- =============================================================
-- HW3 - Part 6 (Alternative): Real-time Analytics with Flink SQL
-- Run inside the Flink SQL CLI:
--   docker compose run sql-client
-- =============================================================

-- -----------------------------------------------------------
-- SOURCE: All credit card transactions
-- -----------------------------------------------------------
CREATE TABLE transactions (
    card_number       STRING,
    amount            DECIMAL(10, 2),
    `timestamp`       STRING,
    city              STRING,
    state             STRING,
    merchant          STRING,
    merchant_category STRING,
    currency          STRING,
    device_type       STRING,
    is_international  BOOLEAN,
    card_type         STRING,
    proc_time         AS PROCTIME()
) WITH (
    'connector'                      = 'kafka',
    'topic'                          = 'credit_card_transactions',
    'scan.startup.mode'              = 'earliest-offset',
    'properties.bootstrap.servers'  = 'kafka:29092',
    'format'                         = 'json',
    'json.fail-on-missing-field'     = 'false',
    'json.ignore-parse-errors'       = 'true'
);

-- -----------------------------------------------------------
-- SOURCE: Flagged (fraudulent) transactions
-- -----------------------------------------------------------
CREATE TABLE flagged_transactions (
    card_number       STRING,
    amount            DECIMAL(10, 2),
    `timestamp`       STRING,
    city              STRING,
    state             STRING,
    country           STRING,
    merchant          STRING,
    merchant_category STRING,
    currency          STRING,
    device_type       STRING,
    is_international  BOOLEAN,
    card_type         STRING,
    fraud_reason      STRING,
    proc_time         AS PROCTIME()
) WITH (
    'connector'                      = 'kafka',
    'topic'                          = 'flagged_transactions',
    'scan.startup.mode'              = 'earliest-offset',
    'properties.bootstrap.servers'  = 'kafka:29092',
    'format'                         = 'json',
    'json.fail-on-missing-field'     = 'false',
    'json.ignore-parse-errors'       = 'true'
);


-- =============================================================
-- QUERY 1: Global 10-second tumbling window statistics
-- Shows overall transaction volume and monetary totals.
-- =============================================================
SELECT
    TUMBLE_START(proc_time, INTERVAL '10' SECOND) AS window_start,
    TUMBLE_END(proc_time,   INTERVAL '10' SECOND) AS window_end,
    COUNT(*)                         AS transaction_count,
    SUM(amount)                      AS total_amount,
    MIN(amount)                      AS min_amount,
    MAX(amount)                      AS max_amount,
    AVG(CAST(amount AS DOUBLE))      AS avg_amount
FROM transactions
GROUP BY TUMBLE(proc_time, INTERVAL '10' SECOND);


-- =============================================================
-- QUERY 2: Per-card velocity in 1-minute tumbling windows
-- Cards with >2 transactions per minute may indicate card testing
-- or account takeover.
-- =============================================================
SELECT
    card_number,
    TUMBLE_START(proc_time, INTERVAL '1' MINUTE) AS window_start,
    TUMBLE_END(proc_time,   INTERVAL '1' MINUTE) AS window_end,
    COUNT(*)    AS txn_count,
    SUM(amount) AS total_amount
FROM transactions
GROUP BY card_number, TUMBLE(proc_time, INTERVAL '1' MINUTE)
HAVING COUNT(*) > 2;


-- =============================================================
-- QUERY 3: Merchant category risk breakdown (flagged only)
-- 5-minute window – which merchant categories generate the
-- most fraud flags and highest flagged dollar amounts.
-- =============================================================
SELECT
    merchant_category,
    TUMBLE_START(proc_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(proc_time,   INTERVAL '5' MINUTE) AS window_end,
    COUNT(*)    AS flagged_count,
    SUM(amount) AS flagged_total_amount,
    AVG(CAST(amount AS DOUBLE)) AS avg_flagged_amount
FROM flagged_transactions
GROUP BY merchant_category, TUMBLE(proc_time, INTERVAL '5' MINUTE)
ORDER BY flagged_count DESC;


-- =============================================================
-- QUERY 4: Fraud reason distribution (flagged only)
-- Understand which fraud rules are triggering most frequently.
-- =============================================================
SELECT
    fraud_reason,
    TUMBLE_START(proc_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(proc_time,   INTERVAL '5' MINUTE) AS window_end,
    COUNT(*) AS count
FROM flagged_transactions
GROUP BY fraud_reason, TUMBLE(proc_time, INTERVAL '5' MINUTE)
ORDER BY count DESC;


-- =============================================================
-- QUERY 5: Geographic hot spots – top states for flagged txns
-- =============================================================
SELECT
    state,
    TUMBLE_START(proc_time, INTERVAL '10' MINUTE) AS window_start,
    TUMBLE_END(proc_time,   INTERVAL '10' MINUTE) AS window_end,
    COUNT(*)    AS flagged_count,
    SUM(amount) AS flagged_total
FROM flagged_transactions
GROUP BY state, TUMBLE(proc_time, INTERVAL '10' MINUTE)
ORDER BY flagged_count DESC;
