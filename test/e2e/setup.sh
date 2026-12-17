#!/usr/bin/env bash
# Install the e2e starting point: Rook v1.20.0 and Ceph 19.2.3, the state of a
# cluster that still needs the CVE-2025-30156 upgrade and key rotation.
# Needs KUBECONFIG pointing at a throwaway cluster with three raw disks
# (see README: minikube --driver=qemu2 --extra-disks=3).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
ROOK_FROM=${ROOK_FROM:-v1.20.0}
ROOK_FROM=v${ROOK_FROM#v}

kubectl get nodes >/dev/null

# The cephcsi pin in values/operator.yaml is for Rook 1.20; a 1.19 start keeps its chart's own.
extra=()
case $ROOK_FROM in v1.19.*) extra=(--set csi.cephcsi.tag=null) ;; esac
helm upgrade --install rook-ceph rook-ceph --repo https://charts.rook.io/release --version "$ROOK_FROM" \
  -n rook-ceph --create-namespace -f "$here/values/operator.yaml" ${extra[@]+"${extra[@]}"} --wait --timeout 10m
kubectl -n rook-ceph rollout status deploy/rook-ceph-operator --timeout=5m

helm upgrade --install rook-ceph-cluster rook-ceph-cluster --repo https://charts.rook.io/release --version "$ROOK_FROM" \
  -n rook-ceph --server-side=false -f "$here/values/cluster.yaml" --timeout 10m

echo "waiting for the CephCluster to be Ready with 3 OSDs"
for i in $(seq 1 120); do
  phase=$(kubectl -n rook-ceph get cephcluster rook-ceph -o jsonpath='{.status.phase}' 2>/dev/null || true)
  osds=$(kubectl -n rook-ceph get pods -l app=rook-ceph-osd --field-selector=status.phase=Running -o name 2>/dev/null | wc -l)
  echo "$(date +%T) phase=$phase osds=$osds"
  if [ "$phase" = Ready ] && [ "$osds" -ge 3 ]; then break; fi
  sleep 15
done
kubectl -n rook-ceph rollout status deploy/rook-ceph-tools --timeout=5m
ceph() { kubectl -n rook-ceph exec deploy/rook-ceph-tools -- ceph "$@"; }
echo "waiting for Ceph to report 3 OSDs up and the .mgr pool"
for i in $(seq 1 60); do
  up=$(ceph osd stat -f json 2>/dev/null | jq -r '.num_up_osds // 0')
  if [ "$up" = 3 ] && ceph osd pool ls 2>/dev/null | grep -qx .mgr; then break; fi
  sleep 10
done
ceph -s

# One host: the .mgr pool Rook creates uses a host failure domain and stays
# undersized. Put it on an OSD failure domain like the other test pools.
kubectl -n rook-ceph exec deploy/rook-ceph-tools -- sh -c \
  'ceph osd crush rule create-replicated e2e-osd default osd 2>/dev/null; ceph osd pool set .mgr crush_rule e2e-osd'
# Rook v1.19 runs the CSI plugins itself, and run.sh adds their 1.20
# ServiceAccounts once it has seen preflight refuse without them. v1.20.0
# needs them and the Driver objects to have working volumes at all.
case $ROOK_FROM in v1.20.0) kubectl apply -f "$here/csi-rbac.yaml" -f "$here/csi-drivers.yaml" ;; esac
echo "waiting for all PGs active+clean"
for i in $(seq 1 60); do
  ceph pg stat 2>/dev/null | grep -qE '^[0-9]+ pgs: [0-9]+ active\+clean;' && break
  sleep 10
done
ceph pg stat
