# HW3 Reflection – Real-Time Fraud Detection Pipeline

## Summary

This homework built an end-to-end streaming pipeline for real-time credit card fraud detection using Apache Kafka, ksqlDB, MongoDB, and Apache Flink. Simulated transaction data was produced with Python's Faker library, processed through ksqlDB fraud detection rules, stored in MongoDB, and analyzed at scale with Flink windowed aggregations.

---

## Architecture Overview

```
Faker (Python)
     │
     ▼
transaction_producer.py
     │   (JSON messages)
     ▼
Kafka Topic: credit_card_transactions
     │
     ├──► ksqlDB Stream: transactions
     │         │
     │         ▼ (fraud filter rules)
     │    ksqlDB Stream: flagged_transactions
     │         │
     │         ▼
     │    Kafka Topic: flagged_transactions
     │         │
     │         ├──► mongodb_writer.py ──► MongoDB (fraud_detection.flagged_transactions)
     │         │
     │         └──► flink_analytics.py / flink_analytics.sql
     │                   (windowed aggregations, merchant/card/geo analytics)
     │
     └──► flink_analytics.py (also reads raw transactions for global stats)
```

---

## Fraud Detection Rules (ksqlDB)

| Rule | Condition | Fraud Reason Label |
|------|-----------|--------------------|
| 1 | amount > $500 AND high-risk merchant | HIGH_AMOUNT_HIGH_RISK_MERCHANT |
| 2 | amount > $500 AND is_international | HIGH_AMOUNT_INTERNATIONAL |
| 3 | is_international AND currency ≠ USD | INTERNATIONAL_FOREIGN_CURRENCY |
| 4 | device_type = ATM AND amount > $300 | LARGE_ATM_WITHDRAWAL |
| 5 | amount > $500 (catch-all) | EXCEEDS_AMOUNT_THRESHOLD |

Additionally, a `high_frequency_cards` ksqlDB table flags any card with more than 3 transactions within a 5-minute tumbling window.

---

## Flink Analytics

Five Flink SQL queries provide real-time insight into the flagged transaction stream:

1. **Global 10-second stats** – total/min/max/avg amount every 10 seconds.
2. **Card velocity** – cards with >2 transactions/minute (account takeover signal).
3. **Merchant category breakdown** – which merchant types generate the most fraud flags.
4. **Fraud reason distribution** – frequency of each fraud rule firing.
5. **Geographic hot spots** – top states by flagged transaction count.

---

## Challenges & Solutions

### 1. Serialization of Decimal types
Faker's `pydecimal()` returns a `decimal.Decimal`, which is not JSON-serializable by default. Resolved by casting to `float` in `generate_transaction()` before encoding.

### 2. ksqlDB timestamp handling
The `timestamp` field was sent as a formatted string (`%Y-%m-%dT%H:%M:%S`). ksqlDB requires a `TIMESTAMP` column, but since there is no event-time watermarking needed for simple filters, the field was kept as `VARCHAR` to avoid format-parsing errors on startup.

### 3. Flink PROCTIME vs event time
PyFlink windowed aggregations require either PROCTIME (processing time) or ROWTIME (event time). Since our JSON timestamp is a string and not parsed into a proper `TIMESTAMP(3)` with watermarks, we used `PROCTIME()` as a computed column. For production use, event-time semantics with proper watermarking would be preferred.

### 4. Flink SQL CLI connectivity
When using the `learn-apache-flink-101-exercises` Docker Compose, the Kafka broker is advertised as `kafka:29092` internally. Local Python scripts connect on `localhost:9092`. Both addresses are included in the docker-compose configuration with the `PLAINTEXT_HOST` listener.

### 5. MongoDB + Confluent Cloud networking
When using managed Confluent Cloud instead of local Docker, egress IPs must be copied from `Cluster Settings → Networking` and added to MongoDB Atlas's `IP Access List`. Without this, ksqlDB connectors fail at the TCP-handshake stage even with correct credentials.

---

## Best Practices Discovered

- **Schema Registry**: Using Confluent Schema Registry with AVRO or Protobuf formats enforces schema contracts between producers and consumers and makes ksqlDB queries more robust.
- **Dead-letter topics**: In production, messages that fail deserialization should be routed to a `_dlq` (dead-letter queue) topic rather than silently dropped.
- **Idempotent producers**: Setting `enable.idempotence=True` on the Kafka producer prevents duplicate messages during retries.
- **Indexes in MongoDB**: Creating a compound index on `(card_number, timestamp)` significantly speeds up per-card fraud history lookups.
- **Flink checkpointing**: Enabling periodic checkpoints (e.g., every 60 seconds) ensures at-least-once delivery semantics even if the Flink TaskManager crashes mid-window.

---

## Work Distribution

This assignment was completed individually. The workload breakdown:

| Component | Effort |
|-----------|--------|
| Docker Compose / environment setup | 15% |
| Faker data generation + Kafka producer | 15% |
| ksqlDB stream definitions + fraud rules | 30% |
| MongoDB writer + indexing | 15% |
| Flink PyFlink + SQL analytics | 25% |
