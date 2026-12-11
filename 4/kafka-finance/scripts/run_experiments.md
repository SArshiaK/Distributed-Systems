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

## Bonus — multi-broker kill

Cluster: 3 Kafka brokers (`kafka-0..2`), topics with `replication-factor=3` and `min.insync.replicas=2`. Producer uses `acks=all`.

1. Confirm topology:
   ```powershell
   kubectl get pods -n kafka-finance -l app=kafka
   kubectl exec -n kafka-finance kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bank-events
   ```
2. Start continuous load (in-cluster; host port-forward is unreliable with 3 advertised DNS names):
   ```powershell
   kubectl set env deploy/producer -n kafka-finance PRODUCE_INTERVAL_SEC=2
   kubectl logs -n kafka-finance -l app=producer -f
   ```
3. While load runs, delete one broker:
   ```powershell
   kubectl delete pod -n kafka-finance kafka-1
   ```
4. Check ISR shrinks but produce continues (`acks=all` still succeeds while 2 replicas in sync). After `kafka-1` returns, ISR returns to 3:
   ```powershell
   kubectl exec -n kafka-finance kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bank-events
   kubectl get pods -n kafka-finance -l app=kafka
   ```
5. Optional host script (works best via an in-cluster run): `scripts/exp_produce.py --mode bonus`.

Stop continuous load when done:
```powershell
kubectl set env deploy/producer -n kafka-finance PRODUCE_INTERVAL_SEC-
```
