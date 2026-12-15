#!/usr/bin/env bash
# Builds a fresh minikube VM and runs the whole e2e suite on it.
# Usage: IMAGE=rookguard:<tag> test/e2e/fresh.sh   (run from the repo root)
# Extra minikube flags, e.g. the 4M UEFI image on Ubuntu 24.04+, go in MINIKUBE_FLAGS.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
: "${KUBECONFIG:?set KUBECONFIG to a file for the throwaway cluster}"
: "${IMAGE:?set IMAGE to a locally built rookguard image}"
PROFILE=${PROFILE:-rookguard-e2e}
log() { echo "$(date +%T) $*"; }

log "fresh VM"
minikube delete -p "$PROFILE" >/dev/null 2>&1 || true
# shellcheck disable=SC2086
minikube start -p "$PROFILE" --driver=qemu2 --extra-disks=3 --disk-size=40g --memory=10g --cpus=6 \
  --kubernetes-version=v1.34.3 ${MINIKUBE_FLAGS:-}

log "Rook ${ROOK_FROM:-v1.20.0}, Ceph 19.2.3"
"$here/setup.sh"
kubectl apply -f "$here/writer.yaml"
kubectl -n e2e-io wait pod/writer --for=condition=Ready --timeout=10m

log "controller ($IMAGE)"
# `image load` can report success without loading anything; check, and retry.
for i in 1 2 3; do
  minikube -p "$PROFILE" image load "$IMAGE"
  minikube -p "$PROFILE" image ls | grep -qxF -e "$IMAGE" -e "docker.io/library/$IMAGE" && break
  log "image load did not land (attempt $i)"
  [ "$i" = 3 ] && exit 1
  sleep 10
done
kubectl apply -f "$here/../../deploy/crds.yaml" -f "$here/../../deploy/admission.yaml" \
  -f "$here/../../deploy/rbac.yaml" -f "$here/../../deploy/controller.yaml"
kubectl -n rookguard-system set image deploy/rookguard-controller controller="$IMAGE"
kubectl -n rookguard-system rollout status deploy/rookguard-controller --timeout=5m
kubectl apply -f "$here/tenant.yaml"

"$here/run.sh"
log "write failures over the whole suite: $(kubectl -n e2e-io logs writer | grep -c WRITE-FAIL || true)"
