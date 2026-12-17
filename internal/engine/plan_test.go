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

// A reviewer reads the plan to confirm a post-renderer is applied and whether
// a smoke test runs; both must be stated, not assumed.
func TestDescribeShowsPostRendererAndSmoke(t *testing.T) {
	op := &helmx.Release{PostRenderer: []string{"./patch.sh"}}
	cl := &helmx.Release{PostRenderer: []string{"./cluster-patch.sh"}}
	p, _ := MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.10", RotateDaemonKeys: true}, Releases{Operator: op, Cluster: cl}, "v1.20.0")
	d := p.Describe()
	if strings.Count(d, "through the post-renderer ./patch.sh") != 2 || !strings.Contains(d, "through the post-renderer ./cluster-patch.sh") || !strings.Contains(d, "no smoke test (none configured)") {
		t.Fatal(d)
	}
	p.Smoke = true
	if !strings.Contains(p.Describe(), "volume smoke test") {
		t.Fatal(p.Describe())
	}
}

// The cluster chart renders spec.cephVersion from top-level cephImage (default
// a newer Ceph) as well as from cephClusterSpec.cephVersion, as two keys in one
// map. Both must name the target, so the YAML parser's choice cannot matter.
func TestPlanPinsTopLevelCephImage(t *testing.T) {
	cases := map[string][2]string{
		"quay.io/ceph/ceph:v19.2.7":                   {"quay.io/ceph/ceph", "v19.2.7"},
		"registry.example.com:5000/ceph/ceph:v19.2.7": {"registry.example.com:5000/ceph/ceph", "v19.2.7"},
		"quay.io/ceph/ceph@sha256:0123456789abcdef":   {"quay.io/ceph/ceph@sha256", "0123456789abcdef"},
	}
	for image, want := range cases {
		s := planSnapshot()
		p, err := MakePlan(s, gate.Target{RookVersion: "v1.20.11", CephImage: image, RotateDaemonKeys: true}, Releases{}, "v1.20.0")
		if err != nil {
			t.Fatal(err)
		}
		ci, ok := p.ClusterValues["cephImage"].(map[string]any)
		if !ok || ci["repository"] != want[0] || ci["tag"] != want[1] {
			t.Errorf("%s: cephImage = %v, want %v", image, p.ClusterValues["cephImage"], want)
		}
		if got := ci["repository"].(string) + ":" + ci["tag"].(string); got != image {
			t.Errorf("%s: the chart would render %s", image, got)
		}
	}
	// Unchanged Ceph is pinned too: a newer chart's default must not move it.
	p, err := MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.11"}, Releases{}, "v1.20.0")
	if err != nil {
		t.Fatal(err)
	}
	if ci := p.ClusterValues["cephImage"].(map[string]any); ci["tag"] != "v19.2.3" {
		t.Fatalf("cephImage = %v", ci)
	}
}

// Values set on a release in the config (for example the operator's memory)
// travel with every upgrade of that release and show in the plan.
func TestPlanCarriesReleaseValues(t *testing.T) {
	op := &helmx.Release{Values: map[string]any{"resources": map[string]any{"limits": map[string]any{"memory": "2Gi"}}}}
	p, err := MakePlan(planSnapshot(), gate.Target{RookVersion: "v1.20.11", RotateDaemonKeys: true}, Releases{Operator: op}, "v1.20.0")
	if err != nil {
		t.Fatal(err)
	}
	if p.OperatorRelease.Values["resources"].(map[string]any)["limits"].(map[string]any)["memory"] != "2Gi" {
		t.Fatalf("operator release = %+v", p.OperatorRelease)
	}
	if d := p.Describe(); strings.Count(d, "with resources.limits.memory=2Gi") != 2 {
		t.Fatal(d)
	}
	p.RefreshReleases(Releases{})
	if p.OperatorRelease.Values != nil {
		t.Fatal("refresh kept values the configuration no longer sets")
	}
}
