from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from shared.events import BankEvent  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bank-events")
# 0 = یک دسته بفرست و زنده بمان (مناسب Deployment)
# >0 = هر N ثانیه یک دسته دیگر بفرست
PRODUCE_INTERVAL_SEC = int(os.getenv("PRODUCE_INTERVAL_SEC", "0"))


def send_batch(producer: KafkaProducer) -> None:
    samples = [
        ("A1001", "deposit", 100.0),
        ("A1001", "withdraw", 30.0),
        ("B2002", "deposit", 250.0),
        ("C3003", "transfer", 50.0),
        ("B2002", "withdraw", 10.0),
    ]

    for account_id, event_type, amount in samples:
        event = BankEvent.create(account_id, event_type, amount)
        future = producer.send(
            TOPIC,
            key=account_id,
            value=event.to_json(),
        )
        metadata = future.get(timeout=10)
        print(
            f"sent event_id={event.event_id} account={account_id} "
            f"partition={metadata.partition} offset={metadata.offset}"
        )
        time.sleep(0.2)

    producer.flush()
    print("batch done")


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
    )

    if PRODUCE_INTERVAL_SEC > 0:
        while True:
            send_batch(producer)
            time.sleep(PRODUCE_INTERVAL_SEC)
    else:
        send_batch(producer)
        print("idle (container stays up)")
        while True:
            time.sleep(3600)


if __name__ == "__main__":
    main()
