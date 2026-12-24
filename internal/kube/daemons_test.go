package kube

import (
	"context"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/gengwg/rookguard/internal/snapshot"
)

func TestDaemons(t *testing.T) {
	deployment := func(ns, name string, labels map[string]string) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels}}
	}
	daemon := func(ns, name, kind string, replicas int32, st appsv1.DeploymentStatus) *appsv1.Deployment {
		d := deployment(ns, name, map[string]string{"app": "rook-ceph-" + kind, "rook_cluster": ns, "ceph_daemon_type": kind,
			"rook-version": "v1.20.10", "ceph-version": "19.2.7-0"})
		d.Generation, d.Spec.Replicas, d.Status = 2, &replicas, st
		return d
	}
	// Rook labels these as part of the cluster, but not as Ceph daemons.
	helper := func(name string) *appsv1.Deployment {
		return deployment("rook-ceph", name, map[string]string{"app": name, "rook_cluster": "rook-ceph"})
	}
	current := appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1}
	unlabelled := daemon("rook-ceph", "rook-ceph-osd-0", "osd", 1, current)
	delete(unlabelled.Labels, "rook-version")
	delete(unlabelled.Labels, "ceph-version")
	kc := fake.NewClientset(
		daemon("rook-ceph", "rook-ceph-mon-a", "mon", 1, current),
		// A standby that could not be scheduled before the run is not an old pod.
		daemon("rook-ceph", "rook-ceph-mgr-b", "mgr", 1, appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1}),
		unlabelled,
		daemon("rook-ceph", "rook-ceph-osd-1", "osd", 0, appsv1.DeploymentStatus{ObservedGeneration: 2}),
		daemon("rook-ceph", "rook-ceph-osd-2", "osd", 1, appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1}),
		// The new pod does not start, so the old ones keep serving.
		daemon("rook-ceph", "rook-ceph-rgw-a", "rgw", 3, appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 4, UpdatedReplicas: 1, ReadyReplicas: 3}),
		daemon("rook-ceph", "rook-ceph-rgw-b", "rgw", 1, appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 1}),
		helper("rook-ceph-crashcollector-n1"), helper("rook-ceph-exporter-n1"), helper("ceph-object-cosi"),
		deployment("rook-ceph", "rook-ceph-tools", map[string]string{"app": "rook-ceph-tools"}),
		daemon("other", "rook-ceph-osd-9", "osd", 1, current),
	)
	c := &Client{Kube: kc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.daemons(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d := func(name string, oldPods bool) snapshot.Daemon {
		return snapshot.Daemon{Name: name, RookVersion: "v1.20.10", CephVersion: "19.2.7-0", OldPods: oldPods}
	}
	want := []snapshot.Daemon{
		d("rook-ceph-mgr-b", false), d("rook-ceph-mon-a", false), {Name: "rook-ceph-osd-0"}, d("rook-ceph-osd-1", false),
		d("rook-ceph-osd-2", true), d("rook-ceph-rgw-a", true), d("rook-ceph-rgw-b", true),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("daemons\n got %+v\nwant %+v", got, want)
	}
}
