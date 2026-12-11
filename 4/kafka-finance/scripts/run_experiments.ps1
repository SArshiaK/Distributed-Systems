# Assignment 4 experiments runner (PowerShell). Evidence goes to docs/experiment-results.md
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$Out = Join-Path $Root "docs\experiment-results.md"
$Ns = "kafka-finance"
$Py = Join-Path $Root ".venv\Scripts\python.exe"
if (-not (Test-Path $Py)) { $Py = "python" }

function K([string]$ArgsLine) {
  Invoke-Expression "kubectl $ArgsLine"
}

function Section([string]$Title) {
  "`n## $Title`n" | Add-Content $Out
  Write-Host "`n==== $Title ====" -ForegroundColor Cyan
}

@"
# Experiment Results — Kafka Finance

Generated: $(Get-Date -Format o)
Namespace: $Ns

"@ | Set-Content $Out -Encoding UTF8

# Ensure port-forward for local producer scripts
Get-Process -Name kubectl -ErrorAction SilentlyContinue | Out-Null
$pf = Start-Process -FilePath "kubectl" -ArgumentList "port-forward","-n",$Ns,"kafka-0","9092:9092" -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 2

try {
  # ---------- Exp 1: Parallel consumers ----------
  Section "1) Parallel Consumer Processing"
  K "scale deploy/analytics -n $Ns --replicas=2"
  K "rollout status deploy/analytics -n $Ns --timeout=120s"
  Start-Sleep -Seconds 5
  $desc1 = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group-k8s" 2>&1 | Out-String
  "### Consumer group before/after scale`n``````text`n$desc1``````" | Add-Content $Out
  Write-Host $desc1
  & $Py (Join-Path $Root "scripts\exp_produce.py") --mode many --bootstrap localhost:9092
  Start-Sleep -Seconds 8
  $pods = K "get pods -n $Ns -l app=analytics -o name" 2>&1 | Out-String
  "### Analytics pods`n``````text`n$pods``````" | Add-Content $Out
  $logs = K "logs -n $Ns -l app=analytics --tail=40 --prefix=true" 2>&1 | Out-String
  "### Logs (partition work across pods)`n``````text`n$logs``````" | Add-Content $Out
  "Expected: two members in group; partitions split across pods; both pods process events.`n" | Add-Content $Out

  # ---------- Exp 2: Pod failure / rebalance ----------
  Section "2) Consumer Pod Failure + Rebalance"
  $before = K "get pods -n $Ns -l app=analytics -o wide" 2>&1 | Out-String
  "### Before delete`n``````text`n$before``````" | Add-Content $Out
  $victim = (kubectl get pods -n $Ns -l app=analytics -o jsonpath="{.items[0].metadata.name}")
  "Deleting pod: $victim" | Add-Content $Out
  Write-Host "Deleting $victim"
  K "delete pod -n $Ns $victim --wait=false"
  Start-Sleep -Seconds 3
  & $Py (Join-Path $Root "scripts\exp_produce.py") --mode burst --bootstrap localhost:9092
  Start-Sleep -Seconds 10
  $during = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group-k8s" 2>&1 | Out-String
  "### Group during/after rebalance`n``````text`n$during``````" | Add-Content $Out
  $afterPods = K "get pods -n $Ns -l app=analytics" 2>&1 | Out-String
  "### Pods after recovery`n``````text`n$afterPods``````" | Add-Content $Out
  "Expected: remaining consumer keeps processing; new pod joins; partitions reassigned.`n" | Add-Content $Out

  # ---------- Exp 3: Replay / idempotency ----------
  Section "3) Repeated Event / Replay (idempotency)"
  $c1 = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -tAc `"SELECT COUNT(*) FROM analytics_results WHERE event_id='replay-fixed-001';`"" 2>&1 | Out-String
  "Count before: $c1" | Add-Content $Out
  & $Py (Join-Path $Root "scripts\exp_produce.py") --mode replay --bootstrap localhost:9092
  Start-Sleep -Seconds 8
  $c2 = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -tAc `"SELECT COUNT(*) FROM analytics_results WHERE event_id='replay-fixed-001';`"" 2>&1 | Out-String
  $row = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -c `"SELECT event_id, account_id, amount FROM analytics_results WHERE event_id='replay-fixed-001';`"" 2>&1 | Out-String
  "Count after (must be 1): $c2`n``````text`n$row``````" | Add-Content $Out
  $alog = K "logs -n $Ns -l app=analytics --tail=30 --prefix=true" 2>&1 | Out-String
  "### Analytics log snippet`n``````text`n$alog``````" | Add-Content $Out
  "Expected: same event_id delivered twice → only one DB row (ON CONFLICT DO NOTHING).`n" | Add-Content $Out

  # ---------- Exp 4: Partition key & ordering ----------
  Section "4) Partition Key & Ordering"
  & $Py (Join-Path $Root "scripts\exp_produce.py") --mode order --bootstrap localhost:9092
  Start-Sleep -Seconds 6
  $orderOut = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bank-events --from-beginning --property print.key=true --property print.partition=true --property print.offset=true --timeout-ms 8000" 2>&1 | Out-String
  "### Topic dump (key / partition / value)`n``````text`n$orderOut``````" | Add-Content $Out
  $dbOrder = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -c `"SELECT event_id, account_id, amount, processed_at FROM analytics_results WHERE event_id LIKE 'order-%' ORDER BY account_id, processed_at;`"" 2>&1 | Out-String
  "### DB rows for order-*`n``````text`n$dbOrder``````" | Add-Content $Out
  "Expected: all A1001 share one partition; all B2002 share one partition; per-account offsets increase in send order.`n" | Add-Content $Out

  # ---------- Exp 5: Invalid + DLQ ----------
  Section "5) Invalid Event & DLQ"
  & $Py (Join-Path $Root "scripts\exp_produce.py") --mode invalid --bootstrap localhost:9092
  Start-Sleep -Seconds 8
  $dlq = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bank-events-dlq --from-beginning --timeout-ms 8000" 2>&1 | Out-String
  "### DLQ contents`n``````text`n$dlq``````" | Add-Content $Out
  $bad = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -tAc `"SELECT COUNT(*) FROM analytics_results WHERE event_id='invalid-exp-001';`"" 2>&1 | Out-String
  "Rows in analytics for invalid-exp-001 (must be 0): $bad`n" | Add-Content $Out
  "Expected: invalid goes to bank-events-dlq; not inserted into analytics_results.`n" | Add-Content $Out

  # ---------- Exp 6: Offset restart / replay behavior ----------
  Section "6) Offset Restart"
  $descBefore = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group-k8s" 2>&1 | Out-String
  "### Offsets before reset`n``````text`n$descBefore``````" | Add-Content $Out
  $countBefore = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -tAc `"SELECT COUNT(*) FROM analytics_results;`"" 2>&1 | Out-String
  "analytics_results count before reset: $countBefore" | Add-Content $Out

  # Scale down so reset is allowed, reset to earliest, scale up
  K "scale deploy/analytics -n $Ns --replicas=0"
  K "rollout status deploy/analytics -n $Ns --timeout=120s"
  Start-Sleep -Seconds 3
  $reset = K "exec -n $Ns kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group analytics-group-k8s --reset-offsets --to-earliest --topic bank-events --execute" 2>&1 | Out-String
  "### Reset output`n``````text`n$reset``````" | Add-Content $Out
  K "scale deploy/analytics -n $Ns --replicas=2"
  K "rollout status deploy/analytics -n $Ns --timeout=120s"
  Start-Sleep -Seconds 15
  $countAfter = K "exec -n $Ns postgres-0 -- psql -U kafka -d kafka_finance -tAc `"SELECT COUNT(*) FROM analytics_results;`"" 2>&1 | Out-String
  $dupLogs = K "logs -n $Ns -l app=analytics --tail=50 --prefix=true" 2>&1 | Out-String
  "analytics_results count after replay (should stay ~same): $countAfter`n" | Add-Content $Out
  "### Logs after offset reset (expect many duplicate-skip)`n``````text`n$dupLogs``````" | Add-Content $Out
  "Expected: replaying from earliest re-delivers messages; PRIMARY KEY / ON CONFLICT prevents duplicate financial rows.`n" | Add-Content $Out

  # restore replica count to 1 for normal ops
  K "scale deploy/analytics -n $Ns --replicas=1"
  K "rollout status deploy/analytics -n $Ns --timeout=120s"

  Section "Summary"
  "All six required experiments were executed. See sections above for commands and evidence.`n" | Add-Content $Out
  Write-Host "Results written to $Out" -ForegroundColor Green
}
finally {
  if ($pf -and -not $pf.HasExited) { Stop-Process -Id $pf.Id -Force -ErrorAction SilentlyContinue }
}
