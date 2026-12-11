#!/usr/bin/env bash
set -euo pipefail
NS=kafka-finance
BS=localhost:9092

kubectl exec -n "$NS" kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --create --if-not-exists --topic bank-events --partitions 3 --replication-factor 3 --config min.insync.replicas=2
kubectl exec -n "$NS" kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --create --if-not-exists --topic bank-events-dlq --partitions 1 --replication-factor 3 --config min.insync.replicas=2
kubectl exec -n "$NS" kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --describe --topic bank-events
kubectl exec -n "$NS" kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --list
