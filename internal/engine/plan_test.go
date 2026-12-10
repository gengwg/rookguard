package engine

import (
	"strings"
	"testing"

	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/snapshot"
)

func planSnapshot() snapshot.Snapshot {
	return snapshot.Snapshot{
		Cluster: snapshot.Cluster{
			Image: "quay.io/ceph/ceph:v19.2.3", SpecKeyGeneration: 0,
			Cephx: map[string]snapshot.Cephx{"mon": {KeyGeneration: 1}, "osd": {KeyGeneration: 1}, "admin": {KeyGeneration: 0}},
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"},
		},
		Children: []snapshot.Child{{Kind: "CephObjectStore", Name: "s3", Daemon: snapshot.Cephx{KeyGeneration: 1}}},
		Operator: snapshot.Operator{Image: "docker.io/rook/ceph:v1.20.0", Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"}},
	}
}

func TestPlanFleetCase(t *testing.T) {
	p, err := MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.10", CephImage: "quay.io/ceph/ceph:v19.2.7", RotateDaemonKeys: true}, Releases{}, "v1.20.0")
	if err != nil {
		t.Fatal(err)
	}
	if !p.OperatorChange || p.ClusterMode != "helm" || p.ClusterChartVersion != "v1.20.10" {
		t.Fatalf("plan = %+v", p)
	}
	if strings.Join(p.Steps, ",") != "HoldOperator,ApplyCluster,StartOperator,Watch,Verify" {
		t.Fatalf("steps = %v", p.Steps)
	}
	// Next generation is above every status generation, spec 0 included.
	if p.Target.KeyGeneration != 2 {
		t.Fatalf("key generation = %d", p.Target.KeyGeneration)
	}
	if p.ClusterRelease.ServerSideApply != "false" {
		t.Fatalf("cluster chart should default to client-side apply, got %q", p.ClusterRelease.ServerSideApply)
	}
	if p.ClusterValues["toolbox"].(map[string]any)["image"] != "quay.io/ceph/ceph:v19.2.7" {
		t.Fatal("toolbox image not moved with Ceph")
	}
}

func TestPlanRotationOnlyKeepsChartVersion(t *testing.T) {
	s := planSnapshot()
	s.Operator.Image = "docker.io/rook/ceph:v1.20.10"
	s.Cluster.Image = "quay.io/ceph/ceph:v19.2.7"
	s.Cluster.SpecKeyGeneration = 2
	s.Cluster.Cephx["osd"] = snapshot.Cephx{KeyGeneration: 2}
	p, err := MakePlan(s, gate.Target{RotateDaemonKeys: true}, Releases{}, "v1.20.10")
	if err != nil {
		t.Fatal(err)
	}
	if p.OperatorChange || p.ClusterChartVersion != "v1.20.10" || p.Target.KeyGeneration != 3 {
		t.Fatalf("plan = %+v", p)
	}
	if _, ok := p.ClusterSpec["cephVersion"]; ok {
		t.Fatal("unchanged image in the change set")
	}
	if strings.Join(p.Steps, ",") != "ApplyCluster,Watch,Verify" {
		t.Fatalf("steps = %v", p.Steps)
	}
}

func TestPlanPatchModeAndOverrides(t *testing.T) {
	s := planSnapshot()
	s.Cluster.Owner = snapshot.Owner{}
	p, err := MakePlan(s, gate.Target{CephImage: "quay.io/ceph/ceph:v19.2.7"}, Releases{}, "")
	if err != nil {
		t.Fatal(err)
	}
	if p.ClusterMode != "patch" || p.ClusterRelease != nil {
		t.Fatalf("plan = %+v", p)
	}
	override := &helmx.Release{Name: "my-op", PostRenderer: []string{"./patch.sh"}}
	p, err = MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.10"}, Releases{Operator: override}, "v1.20.0")
	if err != nil {
		t.Fatal(err)
	}
	if p.OperatorRelease.Name != "my-op" || p.OperatorRelease.Namespace != "rook-ceph" || p.OperatorRelease.PostRenderer[0] != "./patch.sh" {
		t.Fatalf("operator release = %+v", p.OperatorRelease)
	}
}

func TestDescribeNamesTheIrreversibleStep(t *testing.T) {
	p, _ := MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.10", RotateDaemonKeys: true}, Releases{}, "v1.20.0")
	if !strings.Contains(p.Describe(), "No rollback after this step") {
		t.Fatal(p.Describe())
	}
}
