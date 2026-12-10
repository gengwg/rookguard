package controller

import (
	"testing"

	"github.com/gengwg/rookguard/internal/gate"
)

func TestAllowedMatchesExactly(t *testing.T) {
	list := []gate.Target{
		{RookVersion: "v1.20.10", CephImage: "quay.io/ceph/ceph:v19.2.7", RotateDaemonKeys: true},
		{RotateDaemonKeys: true},
	}
	ok := []gate.Target{list[0], list[1]}
	no := []gate.Target{
		{RookVersion: "v1.20.10", CephImage: "quay.io/ceph/ceph:v19.2.7"}, // rotation is part of the match
		{RookVersion: "v1.20.11", RotateDaemonKeys: true},
		{CephImage: "quay.io/ceph/ceph:v19.2.7", RotateDaemonKeys: true},
	}
	for _, t1 := range ok {
		if !allowed(list, t1) {
			t.Errorf("not allowed: %+v", t1)
		}
	}
	for _, t1 := range no {
		if allowed(list, t1) {
			t.Errorf("allowed: %+v", t1)
		}
	}
}

func TestConvertSpec(t *testing.T) {
	var spec RequestSpec
	err := convert(map[string]any{
		"policy": "p", "rotateDaemonKeys": true, "requestedBy": "alice",
		"window": map[string]any{"notBefore": "2026-12-15T07:00:00Z", "notAfter": "2026-12-15T11:00:00Z"},
	}, &spec)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Window == nil || spec.Window.NotAfter == nil || spec.Window.NotAfter.UTC().Hour() != 11 || !spec.target().RotateDaemonKeys {
		t.Fatalf("spec = %+v", spec)
	}
}
