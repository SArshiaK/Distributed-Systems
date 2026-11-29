# Bonus I — multi-VM placement + worker interrupt

## Topology

| Component | Node label | Node |
|-----------|------------|------|
| `db-a` / `db-b` / `db-coord` primary | `banking-worker=w1` | `client-vm` (.102) |
| `db-*-standby-local` | same host as primary | `client-vm` |
| `db-*-standby` (remote) | `banking-worker=w2` | `server-backup` (.104) |
| bank replicas | topology spread | both workers |

Independent backups: CronJobs `backup-db-a` / `backup-db-b` → hostPath `/var/banking-backups/` on w1.

## Apply (on .101 as root)

```bash
# from Windows first:
# scp -r "...\3\k8s\multi-vm\bonus1" vboxuser@192.168.56.101:~/

export KUBECONFIG=/etc/kubernetes/admin.conf
bash /home/vboxuser/bonus1/apply-bonus1.sh
bash /home/vboxuser/bonus1/enable-replication.sh
# wait until local standbys Ready
kubectl -n banking get pods -o wide -l tier=data
kubectl -n banking exec db-a-0 -- psql -U bank -d bank -c "SELECT client_addr,state FROM pg_stat_replication;"
```

## Worker interrupt experiment

Run this only when you are ready to show the failure. It promotes the remote standbys and leaves `db-a` / `db-b` at 0 replicas.

```bash
bash /home/vboxuser/bonus1/interrupt-worker.sh client-vm
```

What it does, matching Bonus I: deposits keep hitting the gateway NodePort on `.104` while `client-vm` is drained. The primary disks cannot move, so `db-a-standby-0` and `db-b-standby-0` (already on `server-backup`) are promoted and become the only `role=primary`. Bank and gateway pods schedule onto that same worker. `A1500` must stay unchanged. Do not scale the old StatefulSets back to 1 afterwards.
