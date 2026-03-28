"""
HW3 - Part 5: MongoDB Writer
Consumes flagged transactions from the Kafka topic 'flagged_transactions'
and persists them to MongoDB collection fraud_detection.flagged_transactions.

Usage:
    python mongodb_writer.py
"""

import json
import time
import logging
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient, ASCENDING
from pymongo.errors import ConnectionFailure, BulkWriteError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# -------------------------------------------------------------------
# Configuration – adjust as needed
# -------------------------------------------------------------------
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC     = "flagged_transactions"
KAFKA_GROUP_ID  = "mongodb-writer-group"

MONGO_URI       = "mongodb://localhost:27017"
MONGO_DB        = "fraud_detection"
MONGO_COLL      = "flagged_transactions"
# -------------------------------------------------------------------


def connect_mongo(uri: str, db_name: str, coll_name: str):
    """Connect to MongoDB and return the target collection."""
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    # Verify connection
    client.admin.command("ping")
    log.info("Connected to MongoDB at %s", uri)
    db   = client[db_name]
    coll = db[coll_name]
    # Index on card_number + timestamp for efficient querying
    coll.create_index([("card_number", ASCENDING), ("timestamp", ASCENDING)])
    return coll


def connect_consumer(bootstrap: str, topic: str, group_id: str) -> KafkaConsumer:
    """Create a KafkaConsumer with retry logic."""
    for attempt in range(1, 6):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            log.info("Connected to Kafka at %s, topic=%s", bootstrap, topic)
            return consumer
        except Exception as exc:
            log.warning("Attempt %d/5 to connect Kafka failed: %s", attempt, exc)
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka after 5 attempts.")


def enrich_record(record: dict) -> dict:
    """Normalize ksqlDB uppercase keys to lowercase and add metadata."""
    record = {k.lower(): v for k, v in record.items()}
    record["ingested_at"] = datetime.utcnow().isoformat()
    return record


def main():
    collection = connect_mongo(MONGO_URI, MONGO_DB, MONGO_COLL)
    consumer   = connect_consumer(KAFKA_BOOTSTRAP, KAFKA_TOPIC, KAFKA_GROUP_ID)

    log.info("Listening for flagged transactions…")
    inserted = 0

    try:
        for message in consumer:
            try:
                transaction = message.value
                transaction = enrich_record(transaction)
                result = collection.insert_one(transaction)
                inserted += 1
                log.info(
                    "[%d] Inserted _id=%s  card=****%s  amount=$%.2f  reason=%s",
                    inserted,
                    result.inserted_id,
                    transaction.get("card_number", "????")[-4:],
                    transaction.get("amount", 0),
                    transaction.get("fraud_reason", "UNKNOWN"),
                )
            except Exception as exc:
                log.error("Failed to insert document: %s | record=%s", exc, message.value)
    except KeyboardInterrupt:
        log.info("Stopped by user. Total records inserted: %d", inserted)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
