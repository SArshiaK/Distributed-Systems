from __future__ import annotations

import os
import sys
from pathlib import Path

from kafka import KafkaConsumer

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from shared.db import connect
from shared.dlq import make_dlq_producer, send_to_dlq
from shared.events import BankEvent

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bank-events")
GROUP_ID = os.getenv("KAFKA_GROUP", "analytics-group-db")


def signed_delta(event: BankEvent) -> float:
    return event.amount if event.type == "deposit" else -event.amount


def main() -> None:
    consumer_kwargs = {
        "bootstrap_servers": BOOTSTRAP,
        "group_id": GROUP_ID,
        "auto_offset_reset": "earliest",
        "enable_auto_commit": False,
        "key_deserializer": lambda k: k.decode("utf-8") if k else None,
        "value_deserializer": lambda v: v.decode("utf-8"),
    }
    # لوکال: مثلاً 15000 تا بعد از سکوت تمام شود؛ داخل K8s خالی بگذار تا همیشه گوش بدهد
    timeout_ms = int(os.getenv("CONSUMER_TIMEOUT_MS", "0"))
    if timeout_ms > 0:
        consumer_kwargs["consumer_timeout_ms"] = timeout_ms

    consumer = KafkaConsumer(TOPIC, **consumer_kwargs)

    conn = connect()
    dlq = make_dlq_producer(BOOTSTRAP)
    print(f"analytics+db listening as {GROUP_ID}")

    with conn:
        for msg in consumer:
            raw = msg.value
            try:
                event = BankEvent.from_json(raw)
                event.validate()
            except Exception as exc:
                send_to_dlq(
                    dlq,
                    original_key=msg.key,
                    original_value=raw if isinstance(raw, str) else str(raw),
                    reason=str(exc),
                    source="analytics",
                )
                consumer.commit()
                print(f"sent-to-dlq reason={exc}")
                continue

            delta = signed_delta(event)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO analytics_results
                      (event_id, account_id, event_type, amount, signed_delta)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (event.event_id, event.account_id, event.type, event.amount, delta),
                )
                inserted = cur.rowcount == 1
            conn.commit()

            consumer.commit()
            print(
                f"{'inserted' if inserted else 'duplicate-skip'} "
                f"event_id={event.event_id} account={event.account_id}"
            )

    dlq.close()
    conn.close()
    consumer.close()
    print("done")


if __name__ == "__main__":
    main()
