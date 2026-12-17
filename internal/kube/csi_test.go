package kube

import (
	"context"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gengwg/rookguard/internal/snapshot"
)

func TestCSI(t *testing.T) {
	kc := fake.NewClientset(
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "ceph-rbd"}, Provisioner: "rook-ceph.rbd.csi.ceph.com"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "other-rbd"}, Provisioner: "other.rbd.csi.ceph.com"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "local"}, Provisioner: "k8s.io/minikube-hostpath"},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "rbd-ctrlplugin-sa", Namespace: "rook-ceph"}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "elsewhere", Namespace: "default"}},
		// The Rook 1.19 chart's own, which the 1.20 chart no longer renders.
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "ceph-csi-rbd-ctrlplugin-sa", Namespace: "rook-ceph",
			Annotations: map[string]string{"meta.helm.sh/release-name": "rook-ceph", "meta.helm.sh/release-namespace": "rook-ceph"}}},
	)
	driver := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "csi.ceph.io/v1", "kind": "Driver",
		"metadata": map[string]any{"name": "rook-ceph.rbd.csi.ceph.com", "namespace": "rook-ceph"},
		"spec":     map[string]any{"nodePlugin": map[string]any{"serviceAccountName": "my-node"}},
	}}
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"}, driver)
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}

	got, err := c.csi(context.Background(), snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Drivers, []string{"rbd"}) {
		t.Errorf("drivers %v, want [rbd]: only this operator's provisioners count", got.Drivers)
	}
	if !reflect.DeepEqual(got.ServiceAccounts, []string{"rbd-ctrlplugin-sa"}) {
		t.Errorf("service accounts %v", got.ServiceAccounts)
	}
	if !reflect.DeepEqual(got.DriverServiceAccounts, map[string]string{"rbd-nodeplugin": "my-node"}) {
		t.Errorf("driver names %v", got.DriverServiceAccounts)
	}
}

// On Rook 1.19 the Driver CRD may be absent: List answers 404, which is no error.
func TestCSIWithoutDriverCRD(t *testing.T) {
	kc := fake.NewClientset(
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "ceph-rbd"}, Provisioner: "rook-ceph.rbd.csi.ceph.com"},
	)
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	dc.PrependReactor("list", "drivers", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(csiDriverGVR.GroupResource(), "")
	})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Drivers, []string{"rbd"}) || got.DriverServiceAccounts != nil {
		t.Errorf("got %+v", got)
	}
}

// csiDriverNamePrefix renames the provisioner, so no StorageClass matches the
// operator's namespace; the node plugin DaemonSet still shows the driver in use.
func TestCSIDriverInUseWithRenamedPrefix(t *testing.T) {
	kc := fake.NewClientset(
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "ceph-rbd"}, Provisioner: "custom.rbd.csi.ceph.com"},
		&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "custom.rbd.csi.ceph.com-nodeplugin", Namespace: "rook-ceph"}},
	)
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Drivers, []string{"rbd"}) {
		t.Errorf("drivers %v, want [rbd]: a node plugin DaemonSet is evidence of use", got.Drivers)
	}
}

// A Driver object alone (static PVs, snapshot classes only) is evidence of use too.
func TestCSIDriverObjectAloneIsInUse(t *testing.T) {
	kc := fake.NewClientset()
	driver := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "csi.ceph.io/v1", "kind": "Driver",
		"metadata": map[string]any{"name": "custom.cephfs.csi.ceph.com", "namespace": "rook-ceph"},
	}}
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"}, driver)
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Drivers, []string{"cephfs"}) {
		t.Errorf("drivers %v, want [cephfs]", got.Drivers)
	}
}

// When the operator's owner is not known to be Helm, a Helm-owned account can
// still be deleted by its release, so it must not count as present.
func TestCSIHelmOwnedAccountDoesNotCountWhenOwnerUnknown(t *testing.T) {
	helm := map[string]string{"meta.helm.sh/release-name": "other", "meta.helm.sh/release-namespace": "rook-ceph"}
	kc := fake.NewClientset(
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "ceph-csi-rbd-ctrlplugin-sa", Namespace: "rook-ceph", Annotations: helm}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "rbd-nodeplugin-sa", Namespace: "rook-ceph"}},
	)
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.ServiceAccounts, []string{"rbd-nodeplugin-sa"}) {
		t.Errorf("service accounts %v, want only the unowned one", got.ServiceAccounts)
	}
}

// Rook's built-in CSI (no ceph-csi-operator) names its node plugins csi-rbdplugin and
// csi-cephfsplugin, and a driver may have no csiDriverNamePrefix at all.
func TestCSIDriverInUseFromBuiltinPluginAndUnprefixedName(t *testing.T) {
	kc := fake.NewClientset(
		&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "csi-cephfsplugin", Namespace: "rook-ceph"}},
		&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "rbd.csi.ceph.com-nodeplugin", Namespace: "rook-ceph"}},
	)
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Drivers, []string{"cephfs", "rbd"}) {
		t.Errorf("drivers %v, want [cephfs rbd]", got.Drivers)
	}
}

// A Helm-owned operator does not exclude a Helm-owned account of another release.
func TestCSIHelmOwnedAccountOfAnotherReleaseCounts(t *testing.T) {
	other := map[string]string{"meta.helm.sh/release-name": "mine", "meta.helm.sh/release-namespace": "rook-ceph"}
	kc := fake.NewClientset(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "rbd-ctrlplugin-sa", Namespace: "rook-ceph", Annotations: other}})
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.ServiceAccounts, []string{"rbd-ctrlplugin-sa"}) {
		t.Errorf("service accounts %v, want the other release's account to count", got.ServiceAccounts)
	}
}

// An account that names the operator's release but carries no namespace annotation
// is still the release's, so it must not count as present.
func TestCSIOperatorReleaseAccountWithoutNamespaceAnnotationDoesNotCount(t *testing.T) {
	kc := fake.NewClientset(&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "rbd-ctrlplugin-sa", Namespace: "rook-ceph",
		Annotations: map[string]string{"meta.helm.sh/release-name": "rook-ceph"}}})
	dc := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{csiDriverGVR: "DriverList"})
	c := &Client{Kube: kc, Dyn: dc, T: Target{Namespace: "rook-ceph"}.withDefaults()}
	got, err := c.csi(context.Background(), snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ServiceAccounts) != 0 {
		t.Errorf("service accounts %v, want none", got.ServiceAccounts)
	}
}
