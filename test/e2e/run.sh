#!/usr/bin/env bash
# Runs the e2e suite against the cluster in KUBECONFIG (see README.md):
# CLI upgrade with pause/resume, tenant guardrails, then self-service with
# the breaker. Exits non-zero on the first failure.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
rg="$here/../../bin/rookguard"
ROOK_TO=${ROOK_TO:-v1.20.10}
ROOK_TO=v${ROOK_TO#v}
ROOK_FROM=${ROOK_FROM:-v1.20.0}
ROOK_FROM=v${ROOK_FROM#v}
target=(--rook-version "$ROOK_TO" --ceph-image quay.io/ceph/ceph:v19.2.7 --rotate-daemon-keys)
log() { echo "$(date +%T) $*"; }
writefails() { kubectl -n e2e-io logs writer | grep -c WRITE-FAIL || true; }

case $ROOK_FROM in v1.19.*)
  log "0. preflight: Rook 1.20 refused without the CSI plugin ServiceAccounts"
  rc=0; out=$("$rg" check "${target[@]}" --json) || rc=$?
  if [ "$rc" != 3 ] || ! jq -e '.findings[] | select(.reason == "CSIServiceAccountsMissing")' <<<"$out" >/dev/null; then
    log "FAIL: preflight did not refuse a 1.20 upgrade without the CSI plugin ServiceAccounts (exit $rc)"; exit 1
  fi
  kubectl apply -f "$here/csi-rbac.yaml"
  log "0. preflight: ServiceAccounts created" ;;
esac

log "0. rollback: the hold succeeds, the cluster chart cannot be fetched"
for i in $(seq 1 40); do "$rg" check "${target[@]}" >/dev/null && break; sleep 15; done
state=$(mktemp -p . rookguard-state.XXXXXX.json); rm -f "$state"
if "$rg" apply "${target[@]}" --config "$here/config-broken-cluster-chart.yaml" --state-file "$state" --interval 5s --yes; then
  log "FAIL: apply with a broken cluster chart succeeded"; exit 1
fi
jq -r '"0. rollback: \(.phase) \(.reason)"' "$state"
[ "$(jq -r .reason "$state")" = ApplyFailed ]
rm -f "$state"
kubectl -n rook-ceph rollout status deploy/rook-ceph-operator --timeout=5m
[ "$(kubectl -n rook-ceph get deploy rook-ceph-operator -o jsonpath='{.spec.template.spec.containers[0].image}')" = "docker.io/rook/ceph:$ROOK_FROM" ]
[ "$(kubectl -n rook-ceph get cephcluster rook-ceph -o jsonpath='{.spec.cephVersion.image}')" = quay.io/ceph/ceph:v19.2.3 ]
[ -z "$(kubectl -n rook-ceph get cephcluster rook-ceph -o jsonpath='{.metadata.annotations.rookguard\.io/run}')" ]
log "0. rollback: operator back on $ROOK_FROM and running, CephCluster unchanged, lock released"

log "1. CLI: preflight"
for i in $(seq 1 40); do "$rg" check "${target[@]}" >/dev/null && break; sleep 15; done
"$rg" check "${target[@]}"
before=$(writefails)

log "1. CLI: apply, stopped while it waits for the new operator, then resumed"
state=$(mktemp -p . rookguard-state.XXXXXX.json); rm -f "$state"
"$rg" apply "${target[@]}" --config "$here/config.yaml" --state-file "$state" --interval 15s --yes &
apply=$!
op() { kubectl -n rook-ceph get deploy rook-ceph-operator -o jsonpath="$1"; }
until [ "$(jq -r .step "$state" 2>/dev/null)" = Watch ] || { [ "$(jq -r .step "$state" 2>/dev/null)" = StartOperator ] &&
  [ "$(op '{.spec.replicas}')" = 1 ] && [ "$(op '{.spec.template.spec.containers[0].image}')" = "docker.io/rook/ceph:$ROOK_TO" ]; }; do sleep 1; done
sleep 3
kill -TERM $apply; wait $apply || true
stopped=$(jq -r .step "$state")
[ "$stopped" = StartOperator ] || log "1. CLI: WARNING: stopped at $stopped, so the interrupted start was not exercised"
log "1. CLI: stopped at $stopped; resuming with the same command"
"$rg" apply "${target[@]}" --config "$here/config.yaml" --state-file "$state" --interval 15s --yes &
apply=$!
until [ "$(jq -r .step "$state" 2>/dev/null)" = Watch ]; do sleep 5; done
[ "$(jq -r '.pausedBy // ""' "$state")" = "" ] || { log "FAIL: resumed run is held: $(jq -r .message "$state")"; exit 1; }
log "1. CLI: watching after the resume: $(jq -r .message "$state")"
"$rg" pause --by e2e; sleep 45
[ "$(kubectl -n rook-ceph get deploy rook-ceph-operator -o jsonpath='{.spec.replicas}')" = 0 ]
"$rg" resume
wait $apply
rm -f "$state"
log "1. CLI: write failures during the run: $(( $(writefails) - before ))"
# The config's release values landed with the upgrade, and the cluster chart's
# top-level cephImage names the same Ceph as cephClusterSpec.cephVersion.
[ "$(op '{.spec.template.spec.containers[0].resources.limits.memory}')" = 2Gi ] || { log "FAIL: operator memory limit not raised"; exit 1; }
[ "$(helm -n rook-ceph get values rook-ceph-cluster -o json | jq -r '.cephImage.repository + ":" + .cephImage.tag')" = quay.io/ceph/ceph:v19.2.7 ] ||
  { log "FAIL: cephImage not pinned to the target"; exit 1; }
log "1. CLI: operator limit 2Gi from the config, cephImage pinned to the target"

log "2. tenant guardrails"
alice() { kubectl --as=alice --as-group=storage-tenants "$@"; }
refused() { if "$@" >/dev/null 2>&1; then log "FAIL: allowed: $*"; exit 1; fi; }
mk() { printf 'apiVersion: rookguard.io/v1alpha1\nkind: StorageUpgrade\nmetadata: {name: %s, namespace: %s %s}\nspec: {policy: e2e, requestedBy: %s, %s}\n' "$@"; }
refused alice create -f <(mk g1 team-a "" bob "rotateDaemonKeys: true")
refused alice create -f <(mk g2 team-a ", annotations: {rookguard.io/clear-breaker: x}" alice "rotateDaemonKeys: true")
refused alice create -f <(mk g3 default "" alice "rotateDaemonKeys: true")
refused alice create -f <(mk g4 team-a "" alice "cephImage: ''")
alice create -f <(mk g5 team-a "" alice "rookVersion: v1.20.11, rotateDaemonKeys: true") >/dev/null
refused alice -n team-a patch storageupgrade g5 --type merge -p '{"spec":{"rookVersion":"v1.20.10"}}'
for i in $(seq 1 12); do [ "$(kubectl -n team-a get su g5 -o jsonpath='{.status.reason}')" = TargetNotAllowed ] && break; sleep 5; done
[ "$(kubectl -n team-a get su g5 -o jsonpath='{.status.reason}')" = TargetNotAllowed ]
alice -n team-a delete su g5 >/dev/null
log "2. tenant guardrails: all refused or rejected"

log "3. self-service with the breaker"
REQ=rotate-$(date +%s) "$here/self-service.sh"
log "PASS"
