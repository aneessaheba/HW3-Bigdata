# HW3 – Real-Time Credit Card Fraud Detection

## Files

| File | Purpose |
|------|---------|
| `docker-compose.yml` | Spins up Zookeeper, Kafka, Schema Registry, ksqlDB, MongoDB |
| `transaction_producer.py` | Generates fake transactions with Faker and publishes to Kafka |
| `ksqldb_setup.sql` | ksqlDB stream definitions and fraud-detection filter queries |
| `mongodb_writer.py` | Consumes flagged_transactions topic and persists to MongoDB |
| `flink_analytics.py` | PyFlink windowed analytics (tumbling windows, card velocity) |
| `flink_analytics.sql` | Flink SQL equivalent (run inside Flink SQL CLI) |
| `requirements.txt` | Python dependencies |
| `reflection.md` | Learning reflection, challenges, and best practices |

## Quick Start

### 1. Install Python dependencies
```bash
pip install -r requirements.txt
```

### 2. Start the infrastructure
```bash
docker-compose up -d
# Wait ~30 seconds for all services to be healthy
```

### 3. Run the transaction producer
```bash
python transaction_producer.py
```

### 4. Apply ksqlDB fraud detection queries
```bash
# Open the ksqlDB CLI
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088

# Inside the CLI, run the setup script:
RUN SCRIPT '/path/to/ksqldb_setup.sql';
# Or paste statements manually from ksqldb_setup.sql
```

### 5. Start the MongoDB writer
```bash
# In a separate terminal
python mongodb_writer.py
```

### 6. Run Flink analytics

**Option A – PyFlink (requires apache-flink installed):**
```bash
python flink_analytics.py
```

**Option B – Flink SQL CLI (via Docker):**
```bash
git clone https://github.com/confluentinc/learn-apache-flink-101-exercises.git
cd learn-apache-flink-101-exercises
docker compose up --build -d
docker compose run sql-client
# Paste queries from flink_analytics.sql
```

### 7. Query MongoDB results
```bash
docker exec -it mongodb mongosh fraud_detection --eval \
  'db.flagged_transactions.find().sort({ingested_at:-1}).limit(10).pretty()'
```

## Kafka Topics Created

| Topic | Description |
|-------|-------------|
| `credit_card_transactions` | Raw simulated transactions (producer output) |
| `flagged_transactions` | Fraud-flagged transactions (ksqlDB output) |
| `card_activity_window` | Per-card 5-min tumbling window aggregates |
| `high_frequency_cards` | Cards with >3 transactions in 5 minutes |
