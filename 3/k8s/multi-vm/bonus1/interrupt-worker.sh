#!/usr/bin/env bash
# Bonus I: under load, drain worker w1. Shard primaries cannot move (their
# disk is on w1), so the remote standby already running on w2 is promoted
# and becomes the only writer. App pods reschedule onto w2.
# Run on the control plane. Do not scale db-a / db-b back to 1 afterwards.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-/etc/kubernetes/admin.conf}"
WORKER="${1:-client-vm}"
NS=banking
GW="${GW:-http://192.168.56.104:30081}"

balance() {
  local pod="$1" acct="$2"
  kubectl -n "$NS" exec "$pod" -- psql -U bank -d bank -tAc \
    "SELECT balance FROM accounts WHERE account_id='${acct}';"
}

echo "==> balances before"
A_BEFORE=$(balance db-a-0 A0600)
B_BEFORE=$(balance db-b-0 A1500)
echo "A0600=$A_BEFORE A1500=$B_BEFORE"

echo "==> concurrent deposits through NodePort on the worker that stays up"
python3 - "$GW" >/tmp/bonus1-load.log 2>&1 <<'PY' &
import json, sys, time, urllib.request
url = sys.argv[1].rstrip("/") + "/transaction"
body = json.dumps({"action": "deposit", "account": "A0600", "amount": 1}).encode()
while True:
    try:
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=2).read()
    except Exception:
        pass
    time.sleep(0.3)
PY
LOAD_PID=$!
sleep 3

cleanup() { kill "$LOAD_PID" 2>/dev/null || true; }
trap cleanup EXIT

echo "==> cordon+drain $WORKER"
kubectl cordon "$WORKER"
kubectl drain "$WORKER" --ignore-daemonsets --delete-emptydir-data --force --timeout=180s || true

echo "==> keep the old primaries from coming back as a second writer"
kubectl -n "$NS" scale sts/db-a sts/db-b --replicas=0
kubectl -n "$NS" wait --for=delete pod/db-a-0 --timeout=120s || true
kubectl -n "$NS" wait --for=delete pod/db-b-0 --timeout=120s || true

promote() {
  local shard="$1"
  local pod="db-${shard}-standby-0"
  echo "==> promote $pod (already on the healthy worker)"
  kubectl -n "$NS" wait --for=condition=Ready "pod/$pod" --timeout=180s
  kubectl -n "$NS" exec "$pod" -- psql -U bank -d bank -c "SELECT pg_promote();"
  # Label the running pod only. Patching the StatefulSet restarts it, and the
  # restart cannot be scheduled: both writers would then be forced onto one node.
  kubectl -n "$NS" label "pod/$pod" role=primary --overwrite
}

promote a
promote b

echo "==> writers and balances"
for _ in 1 2 3 4 5 6 7 8 9 10; do
  EA=$(kubectl -n "$NS" get endpoints db-a-primary -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null || true)
  EB=$(kubectl -n "$NS" get endpoints db-b-primary -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null || true)
  if [ -n "$EA" ] && [ -n "$EB" ]; then
    break
  fi
  sleep 1
done
kubectl -n "$NS" get endpoints db-a-primary db-b-primary
A_AFTER=$(balance db-a-standby-0 A0600 || echo "?")
B_AFTER=$(balance db-b-standby-0 A1500 || echo "?")
echo "A0600 before=$A_BEFORE after=$A_AFTER"
echo "A1500 before=$B_BEFORE after=$B_AFTER (shard B was not deposited)"
echo "==> writers"
kubectl -n "$NS" get pods -l 'role=primary' \
  -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName,SHARD:.metadata.labels.shard-db --no-headers
kubectl -n "$NS" get pods -o wide
kubectl get nodes
echo "DONE. db-a and db-b stay at 0 replicas. Scaling them back to 1 while the standby is primary makes two writers."
