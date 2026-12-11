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
GROUP_ID = os.getenv("KAFKA_GROUP", "fraud-group-db")


def is_suspicious(event: BankEvent) -> tuple[bool, str]:
    if event.amount >= 200:
        return True, "large_amount"
    if event.type == "transfer" and event.amount >= 50:
        return True, "transfer_threshold"
    return False, "ok"


def main() -> None:
    alerts = 0

    consumer_kwargs = {
        "bootstrap_servers": BOOTSTRAP,
        "group_id": GROUP_ID,
        "auto_offset_reset": "earliest",
        "enable_auto_commit": False,
        "key_deserializer": lambda k: k.decode("utf-8") if k else None,
        "value_deserializer": lambda v: v.decode("utf-8"),
    }
    timeout_ms = int(os.getenv("CONSUMER_TIMEOUT_MS", "0"))
    if timeout_ms > 0:
        consumer_kwargs["consumer_timeout_ms"] = timeout_ms

    consumer = KafkaConsumer(TOPIC, **consumer_kwargs)

    conn = connect()
    dlq = make_dlq_producer(BOOTSTRAP)
    print(f"fraud+db listening on {TOPIC} as {GROUP_ID}")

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
                    source="fraud",
                )
                consumer.commit()
                print(f"sent-to-dlq reason={exc}")
                continue

            suspicious, reason = is_suspicious(event)

            if not suspicious:
                consumer.commit()
                print(
                    f"ok account={event.account_id} type={event.type} amount={event.amount}"
                )
                continue

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO fraud_alerts
                      (event_id, account_id, event_type, amount, reason)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event.event_id,
                        event.account_id,
                        event.type,
                        event.amount,
                        reason,
                    ),
                )
                inserted = cur.rowcount == 1
            conn.commit()

            consumer.commit()

            if inserted:
                alerts += 1
                print(
                    f"ALERT inserted reason={reason} account={event.account_id} "
                    f"amount={event.amount} event_id={event.event_id}"
                )
            else:
                print(f"duplicate-skip event_id={event.event_id}")

    dlq.close()
    conn.close()
    consumer.close()
    print(f"done alerts_inserted={alerts}")


if __name__ == "__main__":
    main()
