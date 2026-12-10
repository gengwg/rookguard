#!/usr/bin/env bash
# Self-service e2e: a tenant requests a key rotation through the controller;
# a fault mid-run trips the breaker; a tenant cannot clear it or delete the
# run; an admin repairs and clears it; the tenant pauses and resumes; the run
# succeeds. Needs the controller and test/e2e/tenant.yaml applied.
set -uo pipefail
NS=team-a
REQ=${REQ:-rotate-1}
alice() { kubectl --as=alice --as-group=storage-tenants "$@"; }
field() { kubectl -n $NS get storageupgrade $REQ -o jsonpath="$1" 2>/dev/null; }
log() { echo "$(date +%T) $*"; }
fail() { log "FAIL: $*"; exit 1; }
wait_for() { # jsonpath want timeout-seconds
  local end=$((SECONDS + $3))
  while [ $SECONDS -lt $end ]; do
    [ "$(field "$1")" = "$2" ] && return 0
    sleep 5
  done
  fail "timed out waiting for $1 = $2 (now $(field '{.status.phase}/{.status.step}: {.status.message}'))"
}
operator_replicas() { kubectl -n rook-ceph get deploy rook-ceph-operator -o jsonpath='{.spec.replicas}'; }

log "tenant creates $REQ"
alice create -f - <<EOF || fail "create"
apiVersion: rookguard.io/v1alpha1
kind: StorageUpgrade
metadata: {name: $REQ, namespace: $NS}
spec: {policy: e2e, requestedBy: alice, rotateDaemonKeys: true}
EOF

wait_for '{.status.step}' Watch 180
log "watching: $(field '{.status.message}'); target generation $(field '{.status.plan.target.keyGeneration}')"

log "the CLI waits while the controller's run holds the lock"
"$(dirname "$0")/../../bin/rookguard" check --rotate-daemon-keys | grep RunLock
code=${PIPESTATUS[0]}
[ "$code" = 2 ] || fail "CLI check exit $code while another run holds the lock (want 2)"

log "fault: stop osd-1 and osd-2"
kubectl -n rook-ceph scale deploy rook-ceph-osd-1 rook-ceph-osd-2 --replicas=0
wait_for '{.status.pausedBy}' breaker 300
log "breaker: $(field '{.status.message}')"
[ "$(operator_replicas)" = 0 ] || fail "operator not held at 0"

log "tenant tries to clear the breaker and to delete the run"
alice -n $NS annotate storageupgrade $REQ rookguard.io/clear-breaker=alice 2>&1 | tail -1
alice -n $NS delete storageupgrade $REQ 2>&1 | tail -1
[ "$(field '{.status.pausedBy}')" = breaker ] || fail "tenant changed the breaker pause"
[ -n "$(field '{.metadata.name}')" ] || fail "tenant deleted a paused run"

log "admin repairs the OSDs and clears the breaker"
kubectl -n rook-ceph scale deploy rook-ceph-osd-1 rook-ceph-osd-2 --replicas=1
for i in $(seq 1 60); do
  up=$(kubectl -n rook-ceph exec deploy/rook-ceph-tools -- ceph osd stat -f json 2>/dev/null | jq -r .num_up_osds)
  [ "$up" = 3 ] && break
  sleep 5
done
kubectl -n $NS annotate storageupgrade $REQ rookguard.io/clear-breaker=admin --overwrite
wait_for '{.status.phase}' Running 180
log "resumed: $(field '{.status.message}')"

log "the controller restarts mid-run"
kubectl -n rookguard-system rollout restart deploy/rookguard-controller
kubectl -n rookguard-system rollout status deploy/rookguard-controller --timeout=20m || fail "controller rollout"
[ "$(kubectl -n rookguard-system get pods -l app.kubernetes.io/name=rookguard --field-selector=status.phase=Running -o name | wc -l)" = 1 ] ||
  fail "more than one controller pod running"
wait_for '{.status.phase}' Running 180
log "after the restart: $(field '{.status.message}')"

log "tenant pauses"
alice -n $NS annotate storageupgrade $REQ rookguard.io/pause=alice
wait_for '{.status.pausedBy}' user 120
[ "$(operator_replicas)" = 0 ] || fail "user pause did not hold the operator"
log "paused: $(field '{.status.message}')"
sleep 30
log "tenant resumes"
alice -n $NS annotate storageupgrade $REQ rookguard.io/pause-
wait_for '{.status.phase}' Running 120

wait_for '{.status.phase}' Succeeded 2400
log "PASS: $(field '{.status.message}')"
