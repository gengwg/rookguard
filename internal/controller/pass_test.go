package controller

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gengwg/rookguard/internal/ceph"
	"github.com/gengwg/rookguard/internal/engine"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/snapshot"
)

// events is the order in which the fakes and the API saw things happen.
type events struct{ log []string }

func (e *events) add(s string) { e.log = append(e.log, s) }

func (e *events) first(prefix string) int {
	for i, s := range e.log {
		if strings.HasPrefix(s, prefix) {
			return i
		}
	}
	return -1
}

type cluster struct {
	ev *events
	s  snapshot.Snapshot
}

func (c *cluster) Snapshot(context.Context) (snapshot.Snapshot, error) { return c.s, nil }
func (c *cluster) Pause(context.Context) error {
	c.ev.add("pause")
	c.s.Operator.Replicas, c.s.Operator.ReadyReplicas, c.s.Operator.PausedReplicas = 0, 0, 1
	return nil
}
func (c *cluster) Resume(context.Context) error {
	c.s.Operator.Replicas, c.s.Operator.ReadyReplicas, c.s.Operator.PausedReplicas = 1, 1, 0
	return nil
}
func (c *cluster) PatchCephCluster(context.Context, map[string]any) error { return nil }
func (c *cluster) SetToolboxImage(context.Context, string) error          { return nil }
func (c *cluster) RestartToolbox(context.Context) error                   { return nil }
func (c *cluster) WaitOperator(context.Context, int32, string, time.Duration) error {
	return nil
}
func (c *cluster) Lock(_ context.Context, id string) error {
	c.ev.add("lock")
	c.s.Cluster.RunLock, c.s.Operator.RunLock = id, id
	return nil
}
func (c *cluster) Unlock(context.Context, string, bool) error      { return nil }
func (c *cluster) Clientset() kubernetes.Interface                 { return nil }
func (c *cluster) Ceph(context.Context, ...string) ([]byte, error) { return nil, nil }

type charts struct {
	ev *events
	c  *cluster
}

func (h *charts) Current(helmx.Release) (helmx.Info, error) {
	return helmx.Info{Revision: 1, ChartVersion: "v1.20.0", Status: "deployed"}, nil
}
func (h *charts) Latest(helmx.Release) (int, error) { return 1, nil }
func (h *charts) Upgrade(_ context.Context, r helmx.Release, v string, set map[string]any) (int, error) {
	h.ev.add("helm upgrade " + r.Name)
	if r.Name == "rook-ceph" {
		h.c.s.Operator.Image = "docker.io/rook/ceph:" + v
	} else {
		spec := set["cephClusterSpec"].(map[string]any)
		h.c.s.Cluster.Image = spec["cephVersion"].(map[string]any)["image"].(string)
		if sec, ok := spec["security"].(map[string]any); ok {
			d := sec["cephx"].(map[string]any)["daemon"].(map[string]any)
			h.c.s.Cluster.SpecRotationPolicy = d["keyRotationPolicy"].(string)
			h.c.s.Cluster.SpecKeyGeneration = d["keyGeneration"].(int)
		}
	}
	return 2, nil
}
func (h *charts) Rollback(helmx.Release, int) error { return nil }

func healthy(t *testing.T) *ceph.Status {
	data, err := os.ReadFile("../ceph/testdata/auth-err-clean.json")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ceph.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	return &s
}

func obj(gvr schema.GroupVersionResource, kind, ns, name string, spec, status map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.Group + "/" + gvr.Version, "kind": kind,
		"metadata": map[string]any{"name": name, "uid": "uid-" + name},
		"spec":     spec,
	}}
	if ns != "" {
		u.SetNamespace(ns)
	}
	if status != nil {
		u.Object["status"] = status
	}
	return u
}

var policySpec = map[string]any{
	"cephCluster": map[string]any{"namespace": "rook-ceph"},
	"allowedTargets": []any{map[string]any{
		"rookVersion": "v1.20.10", "cephImage": "quay.io/ceph/ceph:v19.2.7", "rotateDaemonKeys": true,
	}},
}

var requestSpec = map[string]any{
	"policy": "p", "requestedBy": "alice",
	"rookVersion": "v1.20.10", "cephImage": "quay.io/ceph/ceph:v19.2.7", "rotateDaemonKeys": true,
}

func newController(t *testing.T, ev *events, objs ...runtime.Object) (*Controller, *dynamicfake.FakeDynamicClient, *cluster) {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		PolicyGVR: "StorageUpgradePolicyList", RequestGVR: "StorageUpgradeList",
	}, objs...)
	cl := &cluster{ev: ev, s: snapshot.Snapshot{
		Ceph: healthy(t),
		Cluster: snapshot.Cluster{Namespace: "rook-ceph", Name: "rook-ceph", Phase: "Ready",
			Image: "quay.io/ceph/ceph:v19.2.3",
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"}},
		Operator: snapshot.Operator{Image: "docker.io/rook/ceph:v1.20.0", Replicas: 1, ReadyReplicas: 1,
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"}},
	}}
	c := &Controller{Dyn: dyn, Log: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))}
	c.NewEngine = func(ref ClusterRef, cfg engine.Config, log *slog.Logger) (*engine.Engine, error) {
		return &engine.Engine{K: cl, H: &charts{ev: ev, c: cl}, Cfg: cfg, Log: log}, nil
	}
	dyn.PrependReactor("update", "storageupgrades", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "status" {
			u := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			step, _, _ := unstructured.NestedString(u.Object, "status", "step")
			ev.add("status " + step)
		}
		return false, nil, nil
	})
	return c, dyn, cl
}

// The Critical finding of the first review: every irreversible change ran
// in one pass before any state was saved.
func TestStatusIsSavedBeforeEachChange(t *testing.T) {
	ev := &events{}
	c, dyn, _ := newController(t, ev,
		obj(PolicyGVR, "StorageUpgradePolicy", "", "p", policySpec, nil),
		obj(RequestGVR, "StorageUpgrade", "team-a", "r", requestSpec, nil))
	if err := c.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	// start (status HoldOperator) must be saved before the first chart upgrade,
	// and each step's status before the next step's change.
	order := []string{"status HoldOperator", "helm upgrade rook-ceph", "status ApplyCluster", "helm upgrade rook-ceph-cluster", "status StartOperator", "helm upgrade rook-ceph", "status Watch"}
	pos := 0
	for _, want := range order {
		found := -1
		for i := pos; i < len(ev.log); i++ {
			if ev.log[i] == want {
				found = i
				break
			}
		}
		if found < 0 {
			t.Fatalf("%q not in order; events: %v", want, ev.log)
		}
		pos = found + 1
	}
	u, err := dyn.Resource(RequestGVR).Namespace("team-a").Get(context.Background(), "r", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range [][]string{{"status", "runID"}, {"status", "cluster", "namespace"}, {"status", "plan", "steps"}} {
		if _, ok, _ := unstructured.NestedFieldNoCopy(u.Object, f...); !ok {
			t.Errorf("status lacks %v", f)
		}
	}
}

func TestFailedStatusWriteStopsBeforeAnyChange(t *testing.T) {
	ev := &events{}
	c, dyn, _ := newController(t, ev,
		obj(PolicyGVR, "StorageUpgradePolicy", "", "p", policySpec, nil),
		obj(RequestGVR, "StorageUpgrade", "team-a", "r", requestSpec, nil))
	dyn.PrependReactor("update", "storageupgrades", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "status" {
			return true, nil, errors.New("etcd unavailable")
		}
		return false, nil, nil
	})
	_ = c.Pass(context.Background())
	if ev.first("helm upgrade") >= 0 {
		t.Fatalf("changed the cluster after a failed status write: %v", ev.log)
	}
}

func TestStartedRunSurvivesPolicyDeletion(t *testing.T) {
	ev := &events{}
	started := map[string]any{
		"runID": "uid-r", "phase": "Running", "step": "Watch",
		"plan":         map[string]any{"target": map[string]any{"rotateDaemonKeys": true, "keyGeneration": int64(2)}, "steps": []any{"ApplyCluster", "Watch", "Verify"}, "clusterMode": "patch"},
		"cluster":      map[string]any{"namespace": "rook-ceph"},
		"policyConfig": map[string]any{},
	}
	c, dyn, _ := newController(t, ev, obj(RequestGVR, "StorageUpgrade", "team-a", "r", requestSpec, started))
	if err := c.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	u, _ := dyn.Resource(RequestGVR).Namespace("team-a").Get(context.Background(), "r", metav1.GetOptions{})
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	if phase == "Rejected" {
		t.Fatal("deleting the policy rejected a started run")
	}
}
