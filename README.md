# rookguard

Gated, self-service Rook and Ceph upgrades and cephx key rotation for Kubernetes.

rookguard upgrades the Rook operator, the Ceph image, and rotates Ceph's daemon
keys, in the order Rook needs, behind gates that refuse to start on a cluster
that is not ready, pause the rolling restart when it goes wrong, and refuse to
call it done until every daemon has the new version and the new keys. A
platform team writes a policy per cluster; tenants then request upgrades in
their own namespace and pick the window, without cluster-admin rights.

It was written for GPU and storage clouds running Rook at scale, where a Rook
or Ceph upgrade restarts thousands of OSDs under live workloads, and where the
CVE-2025-30156 fix (AES256K cephx keys) has to be rolled across a fleet.

## Why

Rook already upgrades Ceph daemon by daemon and refuses to start at
`HEALTH_ERR`. What it does not do, and what rookguard adds:

| Gap | rookguard |
|---|---|
| A Rook chart upgrade restarts every daemon; a key rotation restarts them again | Holds the operator at 0 while the CRDs, RBAC and the CephCluster change, so the upgrade and the rotation land in one restart pass |
| No pause (cephadm has `ceph orch upgrade pause`) | `rookguard pause` / `resume`, and a breaker that pauses by itself |
| Nothing checks for encrypted OSDs before a rotation (rook/rook#18282 breaks their activation) | Rejects the rotation unless allowed |
| A cordoned storage node silently blocks rotation (Rook skips its daemons) | Waits until no storage node is cordoned |
| Rotation can look finished with some components still on the old generation (reported in rook/rook#18240) | Done means every component's generation and key type, read from `status.cephx` |
| Before Rook v1.20.11 and v1.21.3, an operator restart mid-upgrade leaves Rook "refusing to upgrade" at the expected auth `HEALTH_ERR` (rook/rook#18743, fixed by rook/rook#18759) | Detects it and mutes the two expected checks for a bounded time; the done check still counts muted checks. Dormant on fixed releases |
| The toolbox's admin key stops working mid-rotation, and an older toolbox image cannot parse an AES256K keyring at all (rook/rook#18240) | Restarts the toolbox after two failed reads; rejects a rotation whose toolbox Ceph is too old |
| Self-service means giving tenants Helm and cluster-admin | Tenants create a `StorageUpgrade`; the policy and an admission policy bound what they can ask for |

## How it works

```
check (read-only) → plan → [hold operator → apply cluster → start operator] → watch → verify
                                  └─ rollback on failure ─┘        │
                                                                    └─ breaker / pause
```

1. **Preflight.** Each gate passes, waits (may pass later) or rejects (will not pass for this request):
   - versions: Rook one minor at a time and never down (written `v1.20.10` or `1.20.10`; rookguard uses Rook's `v` tags); Ceph never down; rotation needs Rook 1.19.10+/1.20.6+ and Ceph 19.2.6+/20.2.4+, and a Ceph upgrade into AES256K needs the rotation with it (the auth checks are `HEALTH_ERR` until the keys rotate, so it could never finish alone);
   - ownership: a GitOps-owned CephCluster (Argo CD, Flux) is rejected with the git change to make instead; a Rook version change needs a Helm-managed operator;
   - Ceph: no `HEALTH_ERR` outside an allow list (default: the two CVE auth checks), no blocking warnings, all OSDs up and in, all PGs active+clean, full monitor quorum;
   - Rook: CephCluster and every CephFilesystem, CephObjectStore and CephNFS `Ready`, operator ready, no cordoned storage node, no `ceph.rook.io/do-not-reconcile`, no encrypted OSDs for a rotation (running pods or the spec), a toolbox new enough to authenticate after the rotation, no Helm release left `pending-*`;
   - no other run holds rookguard's lock on the CephCluster or the operator (one operator can serve several clusters).
2. **Lock and baseline.** Before changing anything, rookguard records the Helm revisions and the
   operator image to return to, and takes its lock (an annotation on the CephCluster and on the
   operator Deployment, written with optimistic concurrency). The CLI and the controller use the
   same lock. A run that ends leaving the operator held keeps the lock until a person runs
   `rookguard unlock`.
3. **Apply**, when the Rook version changes (three steps, each checked):
   1. scale the operator to 0, then upgrade the operator chart with `scaleDownOperator=true` and the target `image.tag` (CRDs and RBAC update; nothing reconciles; a release whose values pin the tag still gets the new operator, and an image mismatch rolls back);
   2. upgrade the cluster chart (or merge-patch the CephCluster and the toolbox Deployment when they are not Helm-managed): Ceph image, `security.cephx.daemon` with the next `keyGeneration`, the toolbox image. The Ceph and toolbox images are always pinned, so a newer chart's defaults never roll out a Ceph the plan did not name;
   3. upgrade the operator chart again without `scaleDownOperator`; the new operator upgrades and rotates in one pass.

   Without a Rook change it is the single CephCluster change of Rook's CVE advisory. The operator
   keeps running then and acts on the change at once, so from there the run only goes on to the
   watch: a failure, a timeout or a resume after a crash never undoes it.
4. **Rollback** happens only before the new operator runs, cluster first, then the operator (the other
   order lets the old operator rotate to the old key type). Any Helm revision made after the run
   started is rolled back, failed ones included. If the cluster change cannot be undone, the
   operator chart is not rolled back at all and the operator stays at 0; otherwise the operator runs
   again only if it is back on its baseline image. Anything short of that fails as
   `RollbackIncomplete` with the operator held and the lock kept. Rollback runs on its own context,
   so Ctrl-C or a controller restart never leaves it half done; a cancelled step is simply retried.
   A rollback for a timeout or an expired pause happens only after the lock and the hold are
   confirmed (below), and a run that is held waits for a person however long that takes.
   After step 3, roll forward only: an older Rook cannot read an AES256K admin key. If starting the
   new operator reports an error but it runs, or it is slow to become ready, the run goes on to the
   watch, where the breaker applies; a started run never ends unwatched. A run stopped while
   step 3 waits for the new operator finds it running on resume and goes on to the watch too.
5. **Watch.** Every sample records progress (service keys left on the old type, OSDs down, PGs not
   clean). The breaker trips when OSDs down, PGs not active, slow ops, lost quorum or an unexpected
   `HEALTH_ERR` stay past a threshold for `sustainedFor`; it scales the operator to 0 (Rook starts no
   new restarts, nothing is undone) and only a person clears it, re-holding the operator if anyone
   scales it up meanwhile. Running past `maxDuration` (counted from the start or the last clear, not
   while paused) holds the same way, and a requester's pause longer than `maxPause` (default 2h)
   becomes such a hold: an operator at 0 does no mon failover or OSD replacement. A pause asked on
   the operator itself (`rookguard pause`) is honoured by every run, the controller's included, and
   before the new operator starts. A pause before the new operator starts that outlasts `maxPause`
   rolls the run back, which is still safe then. A Rook operator that stays not ready past
   `sustainedFor` (an image that cannot be pulled, say) trips the breaker too.
   Before every step, rookguard checks that the run still holds its lock. A run that has lost it
   (to another run, to a person's `rookguard unlock`, or a status write lost after the run ended)
   fails as `LockLost` and touches nothing more: the lock's holder owns the cluster. That is also
   how an admin ends a held run for good. Before a step that changes the cluster it also checks
   that, after the hold, the operator is still at 0 on the target version; if not (someone
   released the hold by hand), it holds for a person instead of acting. An operator found held
   with no record of why (a lost status write of a breaker trip) stays held the same way.
6. **Verify.** No `HEALTH_ERR` (muted ones included), all OSDs up and PGs clean, CephCluster and
   children `Ready`, every daemon Deployment labelled with the target Ceph and Rook version and no
   old pods left (Rook reports the new version before it restarts anything, and skips the OSDs of a
   cordoned node; uncordon it, then restart the operator, which does not come back to them by
   itself), mon/mgr/osd/admin and every CephFilesystem,
   CephObjectStore and CephNFS at the target key generation with osd and mgr on `aes256k`, mutes
   removed, then a smoke test: a new RBD and CephFS PVC bind, mount and take a write. The lock is
   released.

## Requirements

- A Rook-managed CephCluster with the Rook toolbox (`rook-ceph-tools`) running: every Ceph read
  goes through it, and without one preflight waits on "cannot read ceph status".
- For a Rook version change, the operator installed with Rook's Helm chart (a CephCluster change
  alone also works on a manifest-installed cluster).
- Kubernetes 1.30 or later for the controller's admission policy; the CLI needs only kubeconfig
  access with rights to the Rook objects.
- Go 1.27.4 or later to build or `go install`.
- cluster-admin to install the controller.

## CLI

```sh
rookguard check  --rook-version v1.20.10 --ceph-image quay.io/ceph/ceph:v19.2.7 --rotate-daemon-keys
rookguard plan   --rook-version v1.20.10 --ceph-image quay.io/ceph/ceph:v19.2.7 --rotate-daemon-keys
rookguard apply  --rook-version v1.20.10 --ceph-image quay.io/ceph/ceph:v19.2.7 --rotate-daemon-keys \
                 --config rookguard.yaml --yes
rookguard pause            # from another terminal; any Rook rollout, not only rookguard's
rookguard resume [--clear-breaker]   # while a run holds the lock, only lifts the request: the run restores the operator
rookguard status
rookguard unlock --run <id> | --force   # abandon a run: it ends as LockLost on its next step
```

`unlock` is not part of resuming: a stopped `apply` resumes with its lock. It abandons a run for good
(a run ended `RollbackIncomplete`, or a hold an admin decides to finish by hand). What the run
applied stays applied, a held operator stays at 0 until `rookguard resume`, and a later rotation
plans the next key generation, which is another restart pass.

`check` exits 0 when every gate passes, 2 when one says wait, 3 when one rejects, so it fits a CI
step or an Argo CD PreSync hook. `apply` keeps its progress in `--state-file`; stopped with Ctrl-C,
SIGTERM or a closed terminal, the same command resumes it; the file is written atomically after every step, and a failed
write stops the run. Common flags: `--kubeconfig`, `--context`, `--namespace`
(CephCluster, default `rook-ceph`), `--cluster`, `--operator-namespace`, `--json`.

`--config` (all optional). A release's `values` go over its deployed values on every upgrade of that release (the operator's only on a Rook version change), and
rookguard's own keys (images, `scaleDownOperator`, the cluster spec it changes) go over them. Use it
for a change that has to land with the upgrade: the operator's memory use rises during a rotation,
and an operator restarted by an OOM kill mid-upgrade is the stall described below.

```yaml
gates:
  allowedErrChecks: [AUTH_INSECURE_SERVICE_KEY_TYPE, AUTH_INSECURE_SERVICE_TICKETS]
  blockingWarnChecks: [...]        # default: MON_DOWN, OSD_DOWN, PG_DEGRADED, SLOW_OPS, OSD_NEARFULL, ...
  allowEncryptedOSDs: false
  maxOSDsDown: 30                  # breaker; 0 is a real limit
  maxPGsNotActivePercent: 2
  sustainedFor: 15m
  fsDegradedFor: 10m               # CephFS may be degraded this long (an MDS failover is seconds)
  csiServiceAccountPrefix: ""      # the rook-ceph chart's csiServiceAccountPrefix, for the CSI gate
releases:                          # default: found from Helm's annotations
  operator:
    name: rook-ceph
    namespace: rook-ceph
    postRenderer: [./my-patch.sh]
    values: {resources: {limits: {memory: 2Gi}}}   # set on every upgrade of this release; the operator's only on a Rook version change
  cluster:  {name: rook-ceph-cluster, serverSideApply: "false"}
smoke: {namespace: storage-tests, rbdStorageClass: ceph-rbd, cephfsStorageClass: cephfs}
maxDuration: 12h
maxPause: 2h
```

## Self-service controller

```sh
kubectl apply -f deploy/crds.yaml -f deploy/admission.yaml -f deploy/rbac.yaml -f deploy/controller.yaml
```

No image is published: build one (`make image`, or `docker build .`), push it to your registry,
and set it in `deploy/controller.yaml` first.

The platform team writes a policy:

```yaml
apiVersion: rookguard.io/v1alpha1
kind: StorageUpgradePolicy
metadata: {name: prod-east}
spec:
  cephCluster: {namespace: rook-ceph}
  requestNamespaces: [team-a]
  allowedTargets:
    - {rookVersion: v1.20.10, cephImage: quay.io/ceph/ceph:v19.2.7, rotateDaemonKeys: true}
    - {rotateDaemonKeys: true}
  requireWindow: true
  config: {gates: {maxOSDsDown: 24, sustainedFor: 10m}, smoke: {rbdStorageClass: ceph-rbd}}
```

and binds `rookguard-requester` in `team-a` and `rookguard-policy-reader` cluster-wide to the tenant
group. A tenant then asks:

```yaml
apiVersion: rookguard.io/v1alpha1
kind: StorageUpgrade
metadata: {name: cve-fix, namespace: team-a}
spec:
  policy: prod-east
  rookVersion: v1.20.10
  cephImage: quay.io/ceph/ceph:v19.2.7
  rotateDaemonKeys: true
  requestedBy: alice@example.com
  window: {notBefore: "2026-12-15T07:00:00Z", notAfter: "2026-12-15T11:00:00Z"}
```

and follows it with `kubectl get su -w` (`Pending` with a reason, `Running`, `Paused`, `Succeeded`,
`Failed`, `Rejected`). Annotating it `rookguard.io/pause=<name>` pauses it; removing the annotation
resumes. What a tenant cannot do:

- ask for anything outside `allowedTargets`, or from a namespace the policy does not list;
- edit a request after creating it (CEL rule on the CRD), or create one in someone else's name
  (`requestedBy` must equal the creating user; ValidatingAdmissionPolicy);
- clear a breaker hold, or pre-set the clear annotation (`rookguard.io/clear-breaker` is for the
  `rookguard:admins` group);
- delete a request once it has started, until it finishes and releases its lock (a run that fails
  leaving the operator held keeps both, for an admin);
- change status or the policy (RBAC).

One run per Ceph cluster at a time; later requests wait as `Pending` (`Busy`, or `RunInProgress`
while another run, the CLI's included, holds the lock). A frozen policy holds new starts; it does
not pause running ones (pause those directly). `window.notAfter` bounds when a run may start, not
when it ends: a rotation started inside the window finishes, or is held, outside it. The controller
runs one replica at a time (leader election) and saves the run's state to the request's status after
every step, on its own context, so a restart resumes where it stopped and no change is made before
the state that leads to it is saved. On shutdown it starts no new step, finishes the one in flight
and records it (the Deployment's grace period is 15 minutes), and only then releases its lease;
the Deployment uses the `Recreate` strategy, so a new controller pod starts after the old one has
gone and two never step the same run. A started run keeps its cluster and policy configuration in its status, so deleting
or editing the policy does not abandon it. List `requestNamespaces` explicitly: empty accepts any
namespace.

**Privilege.** The controller upgrades the Rook charts, which own CRDs and ClusterRoles, so it runs
as cluster-admin. Writing a `StorageUpgradePolicy` is therefore equivalent to cluster-admin: a policy
names Helm releases, chart repositories and a post-renderer command the controller runs. Give the
`rookguard-admin` role only to people who already hold cluster-admin; clearing a breaker needs only
`patch` on requests plus the `rookguard:admins` group. Only the controller writes request status, and
it re-applies the policy's release settings each step rather than trusting what status holds.
Tenants hold only the requester role. Pod: non-root, read-only root filesystem, no capabilities,
`RuntimeDefault` seccomp.

## Behaviour found in testing

From the end-to-end runs (Rook v1.20.0 → v1.20.10, Ceph 19.2.3 → 19.2.7, three OSDs, writes to RBD
and CephFS every second; see `test/e2e`):

- **Field ownership.** With Helm 4's server-side apply, an upgrade by any manager other than `helm`
  conflicts on every field. rookguard applies as `helm` and forces conflicts (`--force-conflicts`)
  only where the release uses server-side apply; Helm refuses the flag otherwise.
- **A failed upgrade still applies.** A Helm upgrade that fails on conflicts leaves a failed
  revision and can have applied part of its manifests, including the new operator image. Rollback
  therefore keys on the latest revision, not the deployed one, and checks the image before letting
  the operator run.
- **An operator restart mid-upgrade stalls Rook v1.20.10.** (rookguard mutes only the two auth
  checks the rotation raises, never another allow-listed `HEALTH_ERR`.) After the mons move to a Ceph with
  AES256K, the auth checks are `HEALTH_ERR` until the rotation ends; a fresh reconcile then refuses
  to continue ("refusing to upgrade"). Pausing, an OOM kill or a node drain all cause it. rookguard
  mutes the two expected checks (sticky, 2h, renewed) and removes the mutes at the end.
- **An MDS can stay in `replay(laggy)` after an outage mid-rotation.** With two of three OSDs stopped
  while Rook rotated the MDS keys, CephFS rank 0 never came back, and Rook could not restart the
  other MDS ("cannot be stopped ... filesystems is currently degraded"), so the rotation stalled.
  Restarting the active MDS pod recovered it. rookguard does not call such a run done (the
  CephFilesystem's keys and phase are part of the done check), and its breaker holds the rollout
  when CephFS stays degraded past `fsDegradedFor` (default 10m), with that remedy in the message.
- **Pausing splits the passes.** After a pause, Rook finished the image upgrade and then made a
  second OSD pass for the rotation. Pause when you need to, but it costs a restart pass.
- **The toolbox needs a restart** once the admin key rotates (`handle_auth_bad_method`, errno 13).
- **Rook v1.20.0 creates no CSI `Driver` objects**, so new PVCs stay Pending until they exist; later
  1.20 releases create them.
- **No Rook 1.20 chart creates the CSI plugins' ServiceAccounts.** ceph-csi-operator runs the
  plugins as `<prefix>{rbd,cephfs}-{ctrl,node}plugin-sa` (or the names a `Driver` sets). The v1.19
  chart renders them and their RBAC with the prefix `ceph-csi-`; the v1.20 chart (checked through
  v1.20.11) renders neither and sets the prefix to `""`, so the upgrade deletes the old ones and the
  new plugin pods are refused at admission. Existing mounts keep working, but no volume provisions or
  mounts on a new node. Preflight therefore refuses a 1.20 target (`CSIServiceAccountsMissing`)
  until the ServiceAccounts exist, outside the operator's own release, for every driver a
  StorageClass, node plugin DaemonSet or Driver object shows in use (`rbd` and `cephfs`; the NFS and
  NVMe-oF CSI drivers are not checked); `test/e2e/csi-rbac.yaml` is an example. It checks that the accounts exist, not
  their RBAC, and discounts only those of a Helm-owned operator release (not one Flux or Argo CD
  manages, which needs `allowGitOpsDrift` anyway). Reading them needs list rights on
  StorageClasses, DaemonSets, ServiceAccounts and `csi.ceph.io` Drivers. Once they exist, the new provisioner waits for the old one's leader lease to expire
  (137s when measured once) before it binds anything.
- **The cluster chart renders `cephVersion` twice.** It renders one `cephVersion` from top-level
  `cephImage` (default a newer Ceph than many clusters run: v20.2.4 in chart v1.20.11) and another
  from `cephClusterSpec.cephVersion`, as two keys in one map, and the parser keeps one of them. Which
  one also decides `allowUnsupported` and `imagePullPolicy`. rookguard sets both to the same image.
- **The operator needs more memory during a rotation.** On larger clusters it was OOM-killed at a
  1Gi limit mid-rotation; set the operator release's `values` (above) to raise it in the same run; it applies when the run changes the Rook version.
- End state on Ceph 19.2.7 with 6.6/6.8 kernels: `HEALTH_WARN` from `AUTH_INSECURE_CLIENT_KEY_TYPE`
  (CSI and rbd-mirror keys stay `aes`; AES256K needs kernel 7.0 on every client node),
  `AUTH_INSECURE_KEYS_ALLOWED`, `AUTH_INSECURE_KEYS_CREATABLE`, and for 2 to 3 hours
  `AUTH_INSECURE_ROTATING_SERVICE_KEY_TYPE`.

## Related work

- Rook's [upgrade guide](https://rook.io/docs/rook/latest/Upgrade/rook-upgrade/),
  [CephX key rotation](https://rook.io/docs/rook/latest/Storage-Configuration/Advanced/cephx-key-rotation/)
  and the [CVE-2025-30156 advisory](https://medium.com/rook-io/rook-advisory-for-ceph-cve-2025-30156-cc1f8dee6da3):
  the procedure rookguard automates.
- cephadm's [`ceph orch upgrade`](https://docs.ceph.com/en/latest/cephadm/upgrade/): health-ordered
  upgrades with pause and resume, outside Kubernetes.
- Red Hat OpenShift Data Foundation's `ocs-operator`: Rook upgrades through OLM, with upgrade-check
  settings on its StorageCluster.
- Node upgrade controllers with the same request-and-gate shape: Rancher's
  [system-upgrade-controller](https://github.com/rancher/system-upgrade-controller) (`Plan`) and
  [tuppr](https://github.com/home-operations/tuppr) (Talos).

## Build and test

```sh
go install github.com/gengwg/rookguard/cmd/rookguard@latest   # the CLI
make test          # unit tests
make build         # bin/rookguard
make image         # rookguard:dev; no image is published, so push it to your registry and set it in deploy/controller.yaml
make e2e           # see test/e2e/README.md: a throwaway minikube VM with three raw disks
```

## Limitations

- A `RollbackIncomplete` run whose final status write is lost leaves the cluster exactly as a held
  run before the cluster change would (lock kept, operator at 0 on the target version), so its
  replay continues the upgrade instead of waiting for a person. The read-back checks keep the
  result consistent; a durable marker on the cluster would close the gap.

- The operator-level `rookguard resume --clear-breaker` clears CLI runs; a controller run's breaker
  is cleared on its StorageUpgrade.
- A request deleted in the moment between taking the lock and the first status write leaves the
  lock behind; `rookguard unlock --run <uid>` releases it.

- Helm-installed Rook for operator upgrades; a manifest-installed operator can still have its
  CephCluster changed (Ceph image, rotation) by merge patch.
- The controller's passes are serial: a long step on one cluster (a chart upgrade, up to minutes)
  delays sampling on the others.
- No check of which Ceph releases a Rook version supports beyond the rotation minimums.
- External-mode CephClusters are out of scope (their keys live on the external cluster).
- CSI and rbd-mirror client key rotation is not done (needs kernel 7.0 on clients).
- One CephCluster per policy.

## License

Apache-2.0; see [LICENSE](LICENSE).
