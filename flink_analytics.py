"""
HW3 - Part 6: Real-time Analytics with Apache Flink (PyFlink)

This application reads flagged transactions from the 'flagged_transactions'
Kafka topic and performs:
  1. Tumbling-window transaction statistics (count, sum, min, max amount)
  2. Per-card velocity analysis in a 1-minute window
  3. Merchant-category risk breakdown in a 5-minute window

Prerequisites:
  - Apache Flink cluster running (or use the Docker Compose from learn-apache-flink-101)
  - PyFlink installed: pip install apache-flink
  - Kafka connector JAR on the Flink classpath

Usage:
    python flink_analytics.py
"""

import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
from pyflink.table.expressions import lit, col
from pyflink.table.window import Tumble

# -------------------------------------------------------------------
# Environment setup
# -------------------------------------------------------------------
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
env      = StreamExecutionEnvironment.get_execution_environment()
table_env = StreamTableEnvironment.create(
    stream_execution_environment=env,
    environment_settings=settings,
)

# Parallelism – set low for local dev; increase for production
env.set_parallelism(1)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

# -------------------------------------------------------------------
# 1. Define the Kafka source table (credit_card_transactions)
# -------------------------------------------------------------------
table_env.execute_sql(f"""
    CREATE TABLE IF NOT EXISTS transactions (
        card_number       STRING,
        amount            DECIMAL(10, 2),
        `timestamp`       STRING,
        location          ROW<city STRING, state STRING, country STRING, zip STRING>,
        merchant          STRING,
        merchant_category STRING,
        currency          STRING,
        device_type       STRING,
        is_international  BOOLEAN,
        card_type         STRING,
        proc_time         AS PROCTIME()
    ) WITH (
        'connector'            = 'kafka',
        'topic'                = 'credit_card_transactions',
        'scan.startup.mode'    = 'earliest-offset',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'format'               = 'json',
        'json.fail-on-missing-field' = 'false',
        'json.ignore-parse-errors'   = 'true'
    )
""")

# -------------------------------------------------------------------
# 2. Define the Kafka source table (flagged_transactions)
# -------------------------------------------------------------------
table_env.execute_sql(f"""
    CREATE TABLE IF NOT EXISTS flagged_transactions (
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
        'connector'            = 'kafka',
        'topic'                = 'flagged_transactions',
        'scan.startup.mode'    = 'earliest-offset',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'format'               = 'json',
        'json.fail-on-missing-field' = 'false',
        'json.ignore-parse-errors'   = 'true'
    )
""")

# -------------------------------------------------------------------
# 3. Print sink for development – replace with Kafka/JDBC in production
# -------------------------------------------------------------------
table_env.execute_sql("""
    CREATE TABLE IF NOT EXISTS print_sink_window_stats (
        window_start   TIMESTAMP(3),
        window_end     TIMESTAMP(3),
        txn_count      BIGINT,
        total_amount   DECIMAL(15, 2),
        min_amount     DECIMAL(10, 2),
        max_amount     DECIMAL(10, 2),
        avg_amount     DOUBLE
    ) WITH (
        'connector' = 'print'
    )
""")

table_env.execute_sql("""
    CREATE TABLE IF NOT EXISTS print_sink_card_velocity (
        card_number    STRING,
        window_start   TIMESTAMP(3),
        window_end     TIMESTAMP(3),
        txn_count      BIGINT,
        total_amount   DECIMAL(15, 2)
    ) WITH (
        'connector' = 'print'
    )
""")

table_env.execute_sql("""
    CREATE TABLE IF NOT EXISTS print_sink_merchant_risk (
        merchant_category STRING,
        window_start      TIMESTAMP(3),
        window_end        TIMESTAMP(3),
        flagged_count     BIGINT,
        total_amount      DECIMAL(15, 2)
    ) WITH (
        'connector' = 'print'
    )
""")

# -------------------------------------------------------------------
# 4. Analytics query A: 10-second tumbling window over ALL transactions
#    – reports global transaction statistics
# -------------------------------------------------------------------
window_stats_stmt = table_env.execute_sql("""
    INSERT INTO print_sink_window_stats
    SELECT
        TUMBLE_START(proc_time, INTERVAL '10' SECOND) AS window_start,
        TUMBLE_END(proc_time,   INTERVAL '10' SECOND) AS window_end,
        COUNT(*)                 AS txn_count,
        SUM(amount)              AS total_amount,
        MIN(amount)              AS min_amount,
        MAX(amount)              AS max_amount,
        AVG(CAST(amount AS DOUBLE)) AS avg_amount
    FROM transactions
    GROUP BY TUMBLE(proc_time, INTERVAL '10' SECOND)
""")

# -------------------------------------------------------------------
# 5. Analytics query B: 1-minute tumbling window per card number
#    – detects high-velocity card usage (potential card testing)
# -------------------------------------------------------------------
card_velocity_stmt = table_env.execute_sql("""
    INSERT INTO print_sink_card_velocity
    SELECT
        card_number,
        TUMBLE_START(proc_time, INTERVAL '1' MINUTE) AS window_start,
        TUMBLE_END(proc_time,   INTERVAL '1' MINUTE) AS window_end,
        COUNT(*)    AS txn_count,
        SUM(amount) AS total_amount
    FROM transactions
    GROUP BY card_number, TUMBLE(proc_time, INTERVAL '1' MINUTE)
    HAVING COUNT(*) > 2
""")

# -------------------------------------------------------------------
# 6. Analytics query C: 5-minute tumbling window per merchant category
#    – from the flagged_transactions topic only
# -------------------------------------------------------------------
merchant_risk_stmt = table_env.execute_sql("""
    INSERT INTO print_sink_merchant_risk
    SELECT
        merchant_category,
        TUMBLE_START(proc_time, INTERVAL '5' MINUTE) AS window_start,
        TUMBLE_END(proc_time,   INTERVAL '5' MINUTE) AS window_end,
        COUNT(*)    AS flagged_count,
        SUM(amount) AS total_amount
    FROM flagged_transactions
    GROUP BY merchant_category, TUMBLE(proc_time, INTERVAL '5' MINUTE)
""")

print("Flink jobs submitted. Streaming analytics running…")
print("Press Ctrl+C to stop.")

# Wait for all jobs (blocking in local mode)
window_stats_stmt.get_job_client().get_job_execution_result().result()
