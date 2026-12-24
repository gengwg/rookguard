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
	rook := func(cluster, app string) map[string]string {
		return map[string]string{"app": app, "rook_cluster": cluster, "rook-version": "v1.20.10", "ceph-version": "19.2.7-0"}
	}
	kc := fake.NewClientset(
		deployment("rook-ceph", "rook-ceph-mon-a", rook("rook-ceph", "rook-ceph-mon")),
		deployment("rook-ceph", "rook-ceph-rgw-a", rook("rook-ceph", "rook-ceph-rgw")),
		deployment("rook-ceph", "rook-ceph-osd-0", map[string]string{"app": "rook-ceph-osd", "rook_cluster": "rook-ceph"}),
		// One of these that Rook cannot update must not hold a storage upgrade.
		deployment("rook-ceph", "rook-ceph-crashcollector-n1", rook("rook-ceph", "rook-ceph-crashcollector")),
		deployment("rook-ceph", "rook-ceph-exporter-n1", rook("rook-ceph", "rook-ceph-exporter")),
		// Rook does not manage these, so it never labels them.
		deployment("rook-ceph", "rook-ceph-tools", map[string]string{"app": "rook-ceph-tools"}),
		deployment("rook-ceph", "rook-ceph-operator", map[string]string{"app": "rook-ceph-operator"}),
		deployment("other", "rook-ceph-osd-9", rook("other", "rook-ceph-osd")),
	)
	c := &Client{Kube: kc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.daemons(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []snapshot.Daemon{
		{Name: "rook-ceph-mon-a", RookVersion: "v1.20.10", CephVersion: "19.2.7-0"},
		{Name: "rook-ceph-osd-0"},
		{Name: "rook-ceph-rgw-a", RookVersion: "v1.20.10", CephVersion: "19.2.7-0"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("daemons\n got %+v\nwant %+v", got, want)
	}
}
