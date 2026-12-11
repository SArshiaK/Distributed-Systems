"""Flexible producer for assignment experiments (run via port-forward or in-cluster)."""

from __future__ import annotations

import argparse
import json
import os
import time
import uuid

from kafka import KafkaProducer


def make_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
    )


def send(
    producer: KafkaProducer,
    topic: str,
    *,
    account_id: str,
    event_type: str,
    amount: float,
    event_id: str | None = None,
) -> None:
    payload = {
        "event_id": event_id or str(uuid.uuid4()),
        "account_id": account_id,
        "type": event_type,
        "amount": amount,
        "currency": "IRR",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    meta = producer.send(topic, key=account_id, value=json.dumps(payload)).get(timeout=15)
    print(
        f"sent event_id={payload['event_id']} key={account_id} "
        f"type={event_type} amount={amount} partition={meta.partition} offset={meta.offset}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "bank-events"))
    parser.add_argument(
        "--mode",
        required=True,
        choices=["burst", "order", "replay", "invalid", "many", "bonus"],
    )
    parser.add_argument(
        "--count",
        type=int,
        default=40,
        help="for bonus mode: how many events to send (default 40)",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.25,
        help="for bonus mode: seconds between events (default 0.25)",
    )
    args = parser.parse_args()
    producer = make_producer(args.bootstrap)

    if args.mode == "burst":
        for i in range(12):
            acct = ["A1001", "B2002", "C3003", "D4004"][i % 4]
            send(producer, args.topic, account_id=acct, event_type="deposit", amount=10 + i)

    elif args.mode == "many":
        for i in range(30):
            acct = f"P{i % 6:04d}"
            send(producer, args.topic, account_id=acct, event_type="deposit", amount=1.0 + i)
            time.sleep(0.05)

    elif args.mode == "order":
        for n, amount in enumerate([11.0, 12.0, 13.0], start=1):
            send(
                producer,
                args.topic,
                account_id="A1001",
                event_type="deposit",
                amount=amount,
                event_id=f"order-A1001-{n}",
            )
        for n, amount in enumerate([21.0, 22.0], start=1):
            send(
                producer,
                args.topic,
                account_id="B2002",
                event_type="deposit",
                amount=amount,
                event_id=f"order-B2002-{n}",
            )

    elif args.mode == "replay":
        # هر اجرا id تازه؛ همان id دو بار فرستاده می‌شود → اول inserted، بعد duplicate-skip
        eid = f"replay-{uuid.uuid4()}"
        print(f"replay using event_id={eid}")
        send(
            producer,
            args.topic,
            account_id="R9001",
            event_type="deposit",
            amount=77.0,
            event_id=eid,
        )
        time.sleep(0.5)
        send(
            producer,
            args.topic,
            account_id="R9001",
            event_type="deposit",
            amount=77.0,
            event_id=eid,
        )

    elif args.mode == "invalid":
        payload = {
            "event_id": "invalid-exp-001",
            "account_id": "Z0001",
            "type": "deposit",
            "amount": -99,
            "currency": "IRR",
            "timestamp": "2026-12-11T00:00:00+00:00",
        }
        meta = producer.send(
            args.topic, key="Z0001", value=json.dumps(payload)
        ).get(timeout=15)
        print(
            f"sent INVALID event_id={payload['event_id']} "
            f"partition={meta.partition} offset={meta.offset}"
        )

    elif args.mode == "bonus":
        # Continuous-ish load for broker-kill demo (acks=all). Prefer in-cluster
        # bootstrap when multi-broker advertised listeners are cluster DNS only.
        ok = 0
        for i in range(args.count):
            acct = f"BONUS{i % 4:04d}"
            try:
                send(
                    producer,
                    args.topic,
                    account_id=acct,
                    event_type="deposit",
                    amount=1.0 + i,
                )
                ok += 1
            except Exception as exc:  # noqa: BLE001 — show broker-loss clearly
                print(f"send-failed i={i} err={exc}")
            time.sleep(args.sleep)
        print(f"bonus acknowledged_ok={ok}/{args.count}")

    producer.flush()
    producer.close()
    print(f"mode={args.mode} done")


if __name__ == "__main__":
    main()
