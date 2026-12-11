"""Send one invalid bank event (amount <= 0) for DLQ testing."""

from __future__ import annotations

import json
import os

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bank-events")


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
    )
    payload = {
        "event_id": "invalid-amount-001",
        "account_id": "Z9999",
        "type": "deposit",
        "amount": -10,
        "currency": "IRR",
        "timestamp": "2026-12-11T00:00:00+00:00",
    }
    producer.send(TOPIC, key="Z9999", value=json.dumps(payload))
    producer.flush()
    producer.close()
    print(f"sent invalid event to {TOPIC}: amount=-10")


if __name__ == "__main__":
    main()
