# Required experiments — how to run

Use `scripts/exp_produce.py` with Kafka port-forward to `localhost:9092`.

| # | Mode / action | What to check |
|---|---|---|
| 1 | scale analytics to 2 + `--mode many` | `kafka-consumer-groups.sh --describe` shows split partitions; both pod logs process |
| 2 | delete one analytics pod + `--mode burst` | new pod appears; LAG returns to 0 |
| 3 | `--mode replay` | one DB row for `replay-fixed-001`; log `duplicate-skip` |
| 4 | `--mode order` | A1001 same partition; B2002 same partition; ordered offsets |
| 5 | `--mode invalid` | DLQ message; 0 rows in analytics for that id |
| 6 | scale to 0 → reset offsets to earliest → scale up | many `duplicate-skip`; no duplicate PK rows |

Full captured evidence: `docs/experiment-results.md`.
