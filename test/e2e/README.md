# End-to-end tests

A real Rook cluster in a throwaway VM: one node, three raw disks, Rook v1.20.0 and Ceph 19.2.3 (a
cluster that still needs the CVE-2025-30156 upgrade). A pod writes to an RBD and a CephFS volume
every second throughout and logs every failed write.

## Cluster

```sh
export KUBECONFIG=$PWD/kubeconfig     # keep it away from real clusters
minikube start -p rookguard-e2e --driver=qemu2 --extra-disks=3 --disk-size=40g \
  --memory=10g --cpus=6 --kubernetes-version=v1.34.3
# Ubuntu 24.04+ ships only the 4M UEFI image:
#   add --qemu-firmware-path=/usr/share/OVMF/OVMF_CODE_4M.fd
make e2e-setup
```

`setup.sh` also applies `csi-rbac.yaml` and `csi-drivers.yaml` on a v1.20.0 start only (a later 1.20.x start gets neither, so set them up by hand) (Rook v1.20.0
creates no CSI `Driver` objects, and no 1.20 chart creates the plugin ServiceAccounts) and puts the
`.mgr` pool on an OSD failure domain (one host). On a 1.19 start, `run.sh` first checks that
preflight refuses the 1.20 target without the ServiceAccounts, then applies `csi-rbac.yaml`.

## Runs

`run.sh` runs both, in order:

1. **CLI** (`rookguard apply`): Rook v1.20.0 → v1.20.10, Ceph 19.2.3 → 19.2.7, daemon keys to
   generation 2, with a `rookguard pause` and `resume` in the middle.
2. **Self-service** (`self-service.sh`, controller in the cluster): tenant `alice` requests a second
   rotation; two OSDs are stopped mid-run; the breaker pauses it; alice can neither clear the breaker
   nor delete the run; an admin repairs and clears; alice pauses and resumes; the run succeeds.

Before them, run the tenant guardrails by hand or let `run.sh` do it: a request in another user's
name, a pre-set clear-breaker annotation, a request outside the policy's namespaces, an empty request
and a spec edit are refused by the API; a version outside the policy is `Rejected`.

A rollback test uses `config-broken-cluster-chart.yaml`: the operator hold succeeds, the cluster
chart cannot be fetched, and the operator must come back on its baseline version, running.

## Results (2026-12-09)

The target Rook version is `ROOK_TO` (default v1.20.10). A fresh run with `ROOK_TO=v1.20.11`,
the first release with rook/rook#18759: **PASS**, 25 min, 0 failed writes; the same steps as below,
ending at Ceph 19.2.7, Rook v1.20.11, daemon keys at generation 3.

Final fresh run, on the released code (`fresh.sh`): **PASS**, 24 min from VM
start, 0 failed writes over the whole suite.

| Run | Result |
|---|---|
| Rollback (step 0) | ApplyFailed and rolled back: operator on v1.20.0 and running, CephCluster unchanged, lock released |
| CLI stopped while it waits for the new operator | SIGTERM during StartOperator with the new operator Deployment at 1 replica on v1.20.10; the same `apply` resumed, rolled forward to the watch ("the new operator is already running") without holding or rolling back, then took a pause and resume and finished; 0 failed writes |
| Tenant guardrails | All refused or rejected |
| Self-service with the breaker | Two OSDs stopped: breaker held the operator at 0 after 41 s; tenant could not clear or delete; admin repaired and cleared |
| Controller restart mid-run | `rollout restart` (Recreate): the old pod released the lease on shutdown, the new pod took it at once and continued the run; one controller pod at a time |
| Finish | Tenant pause and resume, then Succeeded: Ceph 19.2.7, Rook v1.20.10, daemon keys at generation 3 |

The same suite ran into two problems of its own on the way, both fixed in `fresh.sh` and the run
procedure: editing `run.sh` while bash was executing it broke the run (runs now start from a copy of
the commit), and `minikube image load` reported success without loading the image after a VM's
`qemu.pid` went missing (`fresh.sh` now checks the image landed).

Second fresh run, after the first full review's fixes (`fresh.sh`): **PASS**, 0 failed writes,
covering rollback (step 0), the CLI upgrade with a pause, the guardrails, lock contention (the CLI's
`check` waited with `RunInProgress` while the controller's run held the lock) and self-service with
the breaker. In step 3, CephFS rank 0 stayed in `replay(laggy)` after the injected two-OSD outage and
Rook could not restart the standby MDS; rookguard did not call the run done (the CephFilesystem was
`Failure`, its keys at the old generation) until the stuck MDS pod was restarted by hand, after which
the run finished. The breaker now holds such a run after `fsDegradedFor` instead of waiting for
`maxDuration`.

First fresh run (`fresh.sh`): **PASS**, 33 min from VM start, 0 failed writes.

| Run | Result |
|---|---|
| CLI upgrade + rotation, with a pause | Succeeded in 9.5 min: Rook v1.20.10, all daemons on Ceph 19.2.7, mon/mgr/osd/admin at generation 2 (osd, mgr aes256k); 0 failed writes |
| Tenant guardrails | Another user's name, a pre-set clear-breaker, a namespace outside the policy, an empty request and a spec edit refused by the API; a version outside the policy `Rejected` (`TargetNotAllowed`) |
| Self-service with the breaker | Two OSDs stopped mid-rotation: the breaker held the operator at 0 after 44 s (2 OSDs down, 100% of PGs not active); the tenant could not clear it or delete the run; after the admin repaired and cleared it, a tenant pause and resume; Succeeded at generation 3 |

Earlier runs on the same build line also covered:

| Run | Result |
|---|---|
| Rollback (`config-broken-cluster-chart.yaml`) | Operator chart rolled back to its baseline revision; operator on v1.20.0, 1/1 ready; CephCluster unchanged |
| Operator restart mid-upgrade | Rook stopped at "refusing to upgrade"; rookguard muted the two expected checks and Rook continued; mutes removed at the end |
| CLI stop and resume | SIGTERM during the watch, then the same `apply` resumed from the state file and finished |
| Write stalls | Writes never failed. They stalled about 75 s during each injected two-OSD outage (PGs inactive, as intended) and about 45 s once during a rotation; none beyond the writer's normal cadence during the CLI upgrade |
