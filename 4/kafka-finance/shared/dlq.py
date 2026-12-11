from __future__ import annotations

import json
import os
from datetime import datetime, timezone

from kafka import KafkaProducer


def make_dlq_producer(bootstrap: str | None = None) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap or os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        acks="all",
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: v.encode("utf-8"),
    )


def send_to_dlq(
    producer: KafkaProducer,
    *,
    original_key: str | None,
    original_value: str,
    reason: str,
    source: str,
    topic: str | None = None,
) -> None:
    payload = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": source,          # analytics یا fraud
        "reason": reason,
        "original": original_value,
    }
    producer.send(
        topic or os.getenv("KAFKA_DLQ_TOPIC", "bank-events-dlq"),
        key=original_key or "unknown",
        value=json.dumps(payload, ensure_ascii=False),
    )
    producer.flush()