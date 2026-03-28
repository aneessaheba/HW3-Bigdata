"""
HW3 - Part 2 & 3: Generate simulated credit card transactions using Faker
and continuously send them to the Kafka topic 'credit_card_transactions'.
"""

import json
import time
import random
import decimal
from datetime import datetime

import faker
from kafka import KafkaProducer

fake = faker.Faker()

# High-risk merchant categories for fraud signal
HIGH_RISK_MERCHANTS = [
    "Cryptocurrency Exchange",
    "Online Gambling",
    "Wire Transfer Service",
    "Pawn Shop",
    "Money Order Service",
]

DEVICE_TYPES = ["mobile", "web", "POS terminal", "ATM", "contactless"]
CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD"]


def generate_transaction():
    """Generate a single simulated credit card transaction."""
    # Occasionally inject obviously fraudulent transactions (~15% of the time)
    is_suspicious = random.random() < 0.15

    amount = (
        round(random.uniform(500, 5000), 2)   # large amount for suspicious
        if is_suspicious
        else float(fake.pydecimal(positive=True, min_value=1, max_value=499, right_digits=2))
    )

    merchant_category = (
        random.choice(HIGH_RISK_MERCHANTS)
        if is_suspicious
        else fake.bs().split()[0].capitalize() + " Services"
    )

    return {
        "card_number": fake.credit_card_number(),
        "amount": amount,
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S"),
        "location": {
            "city": fake.city(),
            "state": fake.state_abbr(),
            "country": fake.country_code(),
            "zip": fake.zipcode(),
        },
        "merchant": fake.company(),
        "merchant_category": merchant_category,
        "currency": random.choice(CURRENCIES),
        "device_type": random.choice(DEVICE_TYPES),
        "is_international": fake.boolean(chance_of_getting_true=20),
        "card_type": fake.credit_card_provider(),
    }


def create_producer(bootstrap_servers="localhost:9092", retries=5):
    """Create a KafkaProducer with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
            )
            print(f"Connected to Kafka at {bootstrap_servers}")
            return producer
        except Exception as exc:
            print(f"Attempt {attempt}/{retries} failed: {exc}")
            if attempt < retries:
                time.sleep(3)
    raise RuntimeError("Could not connect to Kafka after multiple attempts.")


def main():
    topic = "credit_card_transactions"
    producer = create_producer()
    count = 0

    print(f"Sending transactions to topic '{topic}'. Press Ctrl+C to stop.\n")
    try:
        while True:
            transaction = generate_transaction()
            producer.send(topic, value=transaction)
            producer.flush()
            count += 1
            print(
                f"[{count}] card={transaction['card_number'][-4:]}  "
                f"amount=${transaction['amount']:.2f}  "
                f"city={transaction['location']['city']}  "
                f"merchant={transaction['merchant_category']}"
            )
            time.sleep(1)  # one transaction per second
    except KeyboardInterrupt:
        print(f"\nStopped. Sent {count} transactions total.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
