# Experiment Results — Assignment 4 (Kafka Finance)

Date: 2026-12-11  
Namespace: `kafka-finance`  
Scripts: `scripts/exp_produce.py`, `scripts/run_experiments.ps1`

## 1) Parallel Consumer Processing

**Setup:** `kubectl scale deploy/analytics --replicas=2`

**Evidence — consumer group (2 members, partitions split):**

```text
GROUP               TOPIC        PARTITION  CONSUMER HOST
analytics-group-k8s bank-events  0,1        /10.244.120.126
analytics-group-k8s bank-events  2          /10.244.120.70
```

**Evidence — both pods processed messages** after `exp_produce.py --mode many` (30 events across keys P0000–P0005):

- Pod `...-pvkcp` inserted accounts on partition 2 (P0001/P0003/P0004…)
- Pod `...-sl9pc` inserted accounts on partitions 0/1 (P0000/P0002/P0005…)

**Result:** PASS — parallel consumption inside one group with partition assignment.

## 2) Consumer Pod Failure + Rebalance

**Setup:** Deleted analytics pod `analytics-d658d9458-pvkcp` while producing `--mode burst`.

**Evidence:**

- Deployment created replacement pod (`...-qff79`) while old pod Terminating
- After recovery, group again had members; **LAG = 0** on all partitions
- Burst events were consumed (offsets advanced: e.g. partition 0 → 19, partition 1 → 28)

**Result:** PASS — rebalance + continued processing; no permanent stuck lag.

## 3) Repeated Event / Replay (idempotency)

**Setup:** Sent the same `event_id=replay-fixed-001` twice (`--mode replay`).

**Evidence:**

```text
before COUNT = 0
after  COUNT = 1
DB row: replay-fixed-001 | R9001 | 77
logs: inserted ... then duplicate-skip event_id=replay-fixed-001
```

**Result:** PASS — one financial row only (`ON CONFLICT DO NOTHING`).

## 4) Partition Key & Ordering

**Setup:** `--mode order` for A1001 (3 events) and B2002 (2 events).

**Evidence — producer:**

```text
order-A1001-* → partition 1, offsets 28,29,30 (increasing)
order-B2002-* → partition 0, offsets 21,22 (increasing)
```

**Evidence — DB order by processed_at:**

```text
order-A1001-1, order-A1001-2, order-A1001-3
order-B2002-1, order-B2002-2
```

**Result:** PASS — same account → same partition; per-account order preserved.

## 5) Invalid Event & DLQ

**Setup:** `--mode invalid` (`amount=-99`, `event_id=invalid-exp-001`).

**Evidence:**

```text
analytics log: sent-to-dlq reason=amount must be > 0
DLQ message includes source=analytics, reason, original payload with invalid-exp-001
SELECT COUNT(*) ... WHERE event_id='invalid-exp-001' → 0
```

**Result:** PASS — isolated in `bank-events-dlq`, not written to analytics table.

## 6) Offset Restart

**Setup:**

1. Scale analytics to 0; wait until group has **no active members**
2. `kafka-consumer-groups.sh --reset-offsets --to-earliest --topic bank-events --execute`
3. Scale analytics back to 1

**Evidence:**

```text
NEW-OFFSET for partitions 0,1,2 → 0
After replay: many duplicate-skip lines (37+ in one sample)
```

**Note on row count:** `analytics_results` went 58 → 68. The extra rows are events that had been Kafka-committed earlier without a durable DB commit (pre-`conn.commit()` bug). Event IDs already present were **not** duplicated (`duplicate-skip`). So replay did not create duplicate financial effects for already-stored ids.

**Result:** PASS — offset restart + idempotent reprocessing demonstrated.

## Bonus) Multi-broker failure and replica recovery

**Setup:** 3 brokers, `bank-events` with `replication-factor=3` and `min.insync.replicas=2`. Producer uses `acks=all`. Load from in-cluster `exp_produce.py --mode bonus`. Deleted `kafka-1` during produce.

**Before delete:**

```text
Partition 0 Leader 2  Replicas 2,0,1  Isr 0,1,2
Partition 1 Leader 0  Replicas 0,1,2  Isr 0,1,2
Partition 2 Leader 1  Replicas 1,2,0  Isr 0,1,2
```

**Immediately after delete, while kafka-1 was down / restarting:**

```text
Partition 0 Leader 2  Replicas 2,0,1  Isr 0,2
Partition 1 Leader 0  Replicas 0,1,2  Isr 0,2
Partition 2 Leader 2  Replicas 1,2,0  Isr 0,2
```

**Produce during that window:**

```text
sent event_id=a04f68f7-5407-4b4d-87c8-36e3751f0bfd key=BONUS0000 partition=0 offset=248
...
bonus acknowledged_ok=6/6
```

**Acknowledged event remained available:**

```text
topic read: event_id=a04f68f7-5407-4b4d-87c8-36e3751f0bfd account BONUS0000 amount 1.0
analytics_results: a04f68f7-5407-4b4d-87c8-36e3751f0bfd | BONUS0000 | 1
```

**After kafka-1 became Ready again:**

```text
kafka-1  1/1  Running
Partition 0 Leader 2  Isr 0,1,2
Partition 1 Leader 0  Isr 0,1,2
Partition 2 Leader 2  Isr 0,1,2
```

**Result:** PASS — ISR shrank to the two live brokers, acknowledged produce continued, the acknowledged event stayed readable, and ISR returned to 3 after `kafka-1` recovered. Partition 2 leadership stayed on broker 2.

## How to re-run

```powershell
cd "D:\University\3\Distributed Systems\Assignments\4\kafka-finance"
kubectl port-forward -n kafka-finance kafka-0 9092:9092
# hosts entry for kafka advertised hostname must exist
.\.venv\Scripts\python.exe scripts\exp_produce.py --mode many
```

Or use `scripts/run_experiments.ps1` (ensure analytics scaled to 0 fully before offset reset).
