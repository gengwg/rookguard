package kube

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestOwnerOf(t *testing.T) {
	cases := []struct {
		labels, ann map[string]string
		want        string
	}{
		{nil, map[string]string{"meta.helm.sh/release-name": "rook-ceph-cluster"}, "Helm"},
		// Flux's helm-controller leaves Helm's annotations too; Flux wins.
		{map[string]string{"helm.toolkit.fluxcd.io/name": "rook"}, map[string]string{"meta.helm.sh/release-name": "rook"}, "Flux"},
		{map[string]string{"kustomize.toolkit.fluxcd.io/name": "storage"}, nil, "Flux"},
		{nil, map[string]string{"argocd.argoproj.io/tracking-id": "rook:ceph.rook.io/CephCluster:rook-ceph/rook-ceph"}, "ArgoCD"},
		{map[string]string{"app.kubernetes.io/instance": "x"}, nil, ""},
	}
	for _, c := range cases {
		if got := OwnerOf(c.labels, c.ann).Kind; got != c.want {
			t.Errorf("OwnerOf(%v, %v) = %q, want %q", c.labels, c.ann, got, c.want)
		}
	}
}

func TestClusterOfUpgradeChecks(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"skipUpgradeChecks": true, "continueUpgradeAfterChecksEvenIfNotHealthy": true},
	}}
	c := clusterOf(u)
	if !c.SkipUpgradeChecks || !c.ContinueUpgradeAfterChecksEvenIfNotHealthy {
		t.Errorf("got %+v", c)
	}
}
