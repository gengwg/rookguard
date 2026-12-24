// Package kube reads a Rook cluster into a snapshot and makes the few direct
// changes rookguard needs: patch the CephCluster, scale the operator, restart
// the toolbox and run `ceph` in it.
package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/gengwg/rookguard/internal/ceph"
	"github.com/gengwg/rookguard/internal/snapshot"
)

var (
	CephClusterGVR     = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephclusters"}
	cephFilesystemGVR  = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephfilesystems"}
	cephObjectStoreGVR = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephobjectstores"}
	cephNFSGVR         = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephnfses"}
	csiDriverGVR       = schema.GroupVersionResource{Group: "csi.ceph.io", Version: "v1", Resource: "drivers"}
)

// PausedReplicasAnnotation on the operator Deployment records how many
// replicas it had before rookguard paused it.
const PausedReplicasAnnotation = "rookguard.io/paused-replicas"

// RunAnnotation on the CephCluster and the operator Deployment names the run
// that holds rookguard's lock on them.
const RunAnnotation = "rookguard.io/run"

// ErrLocked means another run holds the lock.
var ErrLocked = errors.New("another rookguard run holds the lock")

// Target names the Rook objects of one cluster.
type Target struct {
	Namespace         string // CephCluster namespace
	Cluster           string // CephCluster name; empty picks the only one
	OperatorNamespace string // defaults to Namespace
	OperatorName      string // defaults to rook-ceph-operator
	ToolboxSelector   string // defaults to app=rook-ceph-tools
	ToolboxName       string // defaults to rook-ceph-tools
}

func (t Target) withDefaults() Target {
	if t.OperatorNamespace == "" {
		t.OperatorNamespace = t.Namespace
	}
	if t.OperatorName == "" {
		t.OperatorName = "rook-ceph-operator"
	}
	if t.ToolboxSelector == "" {
		t.ToolboxSelector = "app=rook-ceph-tools"
	}
	if t.ToolboxName == "" {
		t.ToolboxName = "rook-ceph-tools"
	}
	return t
}

// Client wraps the API clients.
type Client struct {
	Config *rest.Config
	Kube   kubernetes.Interface
	Dyn    dynamic.Interface
	T      Target
	// Kubeconfig and Context are passed on to Helm.
	Kubeconfig, Context string
}

// New builds a client from a kubeconfig path and context (both may be empty:
// the usual loading rules apply, and in a pod the in-cluster config is used).
func New(kubeconfig, kubeContext string, t Target) (*Client, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: kubeContext}).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	cfg.QPS, cfg.Burst = 20, 40
	kc, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	dc, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{Config: cfg, Kube: kc, Dyn: dc, T: t.withDefaults(), Kubeconfig: kubeconfig, Context: kubeContext}, nil
}

// Clientset returns the typed client.
func (c *Client) Clientset() kubernetes.Interface { return c.Kube }

// CephCluster returns the target CephCluster.
func (c *Client) CephCluster(ctx context.Context) (*unstructured.Unstructured, error) {
	r := c.Dyn.Resource(CephClusterGVR).Namespace(c.T.Namespace)
	if c.T.Cluster != "" {
		return r.Get(ctx, c.T.Cluster, metav1.GetOptions{})
	}
	list, err := r.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	if len(list.Items) != 1 {
		return nil, fmt.Errorf("namespace %s has %d CephClusters; name one", c.T.Namespace, len(list.Items))
	}
	return &list.Items[0], nil
}

// Snapshot reads everything the gates need.
func (c *Client) Snapshot(ctx context.Context) (snapshot.Snapshot, error) {
	s := snapshot.Snapshot{Time: time.Now().UTC()}

	cc, err := c.CephCluster(ctx)
	if err != nil {
		return s, fmt.Errorf("read CephCluster: %w", err)
	}
	s.Cluster = clusterOf(cc)

	for _, gvr := range []schema.GroupVersionResource{cephFilesystemGVR, cephObjectStoreGVR, cephNFSGVR} {
		list, err := c.Dyn.Resource(gvr).Namespace(c.T.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return s, fmt.Errorf("list %s: %w", gvr.Resource, err)
		}
		for i := range list.Items {
			s.Children = append(s.Children, childOf(&list.Items[i]))
		}
	}

	op, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return s, fmt.Errorf("read operator Deployment %s/%s: %w", c.T.OperatorNamespace, c.T.OperatorName, err)
	}
	s.Operator = operatorOf(op)

	if tb, err := c.Kube.AppsV1().Deployments(c.T.Namespace).Get(ctx, c.T.ToolboxName, metav1.GetOptions{}); err == nil && len(tb.Spec.Template.Spec.Containers) > 0 {
		s.ToolboxImage = tb.Spec.Template.Spec.Containers[0].Image
		s.ToolboxOwner = OwnerOf(tb.Labels, tb.Annotations)
	} else if err != nil && !apierrors.IsNotFound(err) {
		return s, fmt.Errorf("read toolbox Deployment: %w", err)
	}

	pods, err := c.Kube.CoreV1().Pods(c.T.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "app in (rook-ceph-mon,rook-ceph-mgr,rook-ceph-osd,rook-ceph-mds)"})
	if err != nil {
		return s, fmt.Errorf("list Ceph pods: %w", err)
	}
	nodes := map[string]bool{}
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" {
			nodes[p.Spec.NodeName] = true
		}
		if p.Labels["app"] == "rook-ceph-osd" && p.Labels["encrypted"] == "true" {
			s.EncryptedOSDs++
		}
	}
	names := make([]string, 0, len(nodes))
	for n := range nodes {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		node, err := c.Kube.CoreV1().Nodes().Get(ctx, n, metav1.GetOptions{})
		if err != nil {
			return s, fmt.Errorf("read node %s: %w", n, err)
		}
		s.StorageNodes = append(s.StorageNodes, snapshot.Node{Name: n, Unschedulable: node.Spec.Unschedulable})
	}

	deps, err := c.Kube.AppsV1().Deployments(c.T.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "ceph.rook.io/do-not-reconcile"})
	if err != nil {
		return s, fmt.Errorf("list do-not-reconcile Deployments: %w", err)
	}
	for _, d := range deps.Items {
		s.DoNotReconcile = append(s.DoNotReconcile, d.Name)
	}

	if s.Daemons, err = c.daemons(ctx); err != nil {
		return s, err
	}

	if s.CSI, err = c.csi(ctx, s.Operator.Owner); err != nil {
		return s, err
	}

	out, err := c.Ceph(ctx, "status", "--format", "json")
	if err != nil {
		s.CephErr = err.Error()
	} else if st, err := ceph.Parse(out); err != nil {
		s.CephErr = err.Error()
	} else {
		s.Ceph = &st
	}
	return s, nil
}

// daemons reads the Ceph daemon Deployments: the versions on them and whether
// pods from before the last update may still run, which is how Rook's upgrade
// guide tells a finished upgrade. Readiness is left to the health checks, so a
// pod that was stuck before the run does not hold it. Rook gives the crash
// collectors, the exporters and the COSI driver no ceph_daemon_type, and one
// that it does not update must not hold the run either.
func (c *Client) daemons(ctx context.Context) ([]snapshot.Daemon, error) {
	deps, err := c.Kube.AppsV1().Deployments(c.T.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "rook_cluster=" + c.T.Namespace + ",ceph_daemon_type"})
	if err != nil {
		return nil, fmt.Errorf("list Ceph daemon Deployments: %w", err)
	}
	var out []snapshot.Daemon
	for _, d := range deps.Items {
		want, st := int32(1), d.Status
		if d.Spec.Replicas != nil {
			want = *d.Spec.Replicas
		}
		out = append(out, snapshot.Daemon{
			Name: d.Name, RookVersion: d.Labels["rook-version"], CephVersion: d.Labels["ceph-version"],
			OldPods: st.ObservedGeneration < d.Generation || st.UpdatedReplicas != want || st.Replicas != st.UpdatedReplicas,
		})
	}
	return out, nil
}

// csi reads which CSI drivers of this operator are in use, the
// ServiceAccounts their plugins could run under, and any names a Driver sets.
// ServiceAccounts of the operator's own Helm release do not count: the
// Rook 1.19 chart renders the plugin ServiceAccounts and the 1.20 chart does
// not, so the upgrade deletes them.
var csiDrivers = []string{"rbd", "cephfs"}

// isDriverName reports whether name is the CSI driver name of type d, with or
// without the csiDriverNamePrefix in front ("rbd.csi.ceph.com", "x.rbd.csi.ceph.com").
func isDriverName(name, d string) bool {
	return name == d+".csi.ceph.com" || strings.HasSuffix(name, "."+d+".csi.ceph.com")
}

func (c *Client) csi(ctx context.Context, operator snapshot.Owner) (snapshot.CSI, error) {
	var out snapshot.CSI
	ns := c.T.OperatorNamespace
	scs, err := c.Kube.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return out, fmt.Errorf("list StorageClasses: %w", err)
	}
	// A driver is in use when a StorageClass of this operator provisions with it,
	// or its node plugin runs here, or a Driver object names it. The last two
	// also hold when csiDriverNamePrefix renames the provisioner, and when no
	// StorageClass names it (static PVs, snapshot classes).
	inUse := map[string]bool{}
	for _, sc := range scs.Items {
		for _, d := range csiDrivers {
			if sc.Provisioner == ns+"."+d+".csi.ceph.com" {
				inUse[d] = true
			}
		}
	}
	dss, err := c.Kube.AppsV1().DaemonSets(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return out, fmt.Errorf("list DaemonSets: %w", err)
	}
	for _, ds := range dss.Items {
		for _, d := range csiDrivers {
			// ceph-csi-operator names the node plugin <driver>-nodeplugin; Rook's
			// built-in CSI (ROOK_USE_CSI_OPERATOR=false) creates csi-<d>plugin.
			if isDriverName(strings.TrimSuffix(ds.Name, "-nodeplugin"), d) && strings.HasSuffix(ds.Name, "-nodeplugin") ||
				ds.Name == "csi-"+d+"plugin" {
				inUse[d] = true
			}
		}
	}
	sas, err := c.Kube.CoreV1().ServiceAccounts(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return out, fmt.Errorf("list ServiceAccounts: %w", err)
	}
	for _, sa := range sas.Items {
		// A Helm-owned account can go with a release. Skip the operator's own
		// release's, and every Helm-owned one when the operator's owner is not
		// known to be Helm, so the gate fails closed instead of counting an
		// account the upgrade deletes.
		if rel := sa.Annotations["meta.helm.sh/release-name"]; rel != "" &&
			(operator.Kind != "Helm" || (rel == operator.Release && (sa.Annotations["meta.helm.sh/release-namespace"] == "" || sa.Annotations["meta.helm.sh/release-namespace"] == operator.Namespace))) {
			continue
		}
		out.ServiceAccounts = append(out.ServiceAccounts, sa.Name)
	}
	// Drivers exist only from Rook 1.20.
	drivers, err := c.Dyn.Resource(csiDriverGVR).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return out, fmt.Errorf("list CSI Drivers: %w", err)
	}
	if drivers != nil {
		for _, dr := range drivers.Items {
			for _, d := range csiDrivers {
				if !isDriverName(dr.GetName(), d) {
					continue
				}
				inUse[d] = true
				for field, plugin := range map[string]string{"controllerPlugin": d + "-ctrlplugin", "nodePlugin": d + "-nodeplugin"} {
					if n, _, _ := unstructured.NestedString(dr.Object, "spec", field, "serviceAccountName"); n != "" {
						if out.DriverServiceAccounts == nil {
							out.DriverServiceAccounts = map[string]string{}
						}
						out.DriverServiceAccounts[plugin] = n
					}
				}
			}
		}
	}
	for _, d := range []string{"cephfs", "rbd"} {
		if inUse[d] {
			out.Drivers = append(out.Drivers, d)
		}
	}
	return out, nil
}

func clusterOf(u *unstructured.Unstructured) snapshot.Cluster {
	c := snapshot.Cluster{Namespace: u.GetNamespace(), Name: u.GetName(), UID: string(u.GetUID()), RunLock: u.GetAnnotations()[RunAnnotation], Owner: OwnerOf(u.GetLabels(), u.GetAnnotations())}
	c.EncryptedSpec = encryptedSpec(u)
	c.SkipUpgradeChecks, _, _ = unstructured.NestedBool(u.Object, "spec", "skipUpgradeChecks")
	c.ContinueUpgradeAfterChecksEvenIfNotHealthy, _, _ = unstructured.NestedBool(u.Object, "spec", "continueUpgradeAfterChecksEvenIfNotHealthy")
	c.Image, _, _ = unstructured.NestedString(u.Object, "spec", "cephVersion", "image")
	c.SpecRotationPolicy, _, _ = unstructured.NestedString(u.Object, "spec", "security", "cephx", "daemon", "keyRotationPolicy")
	if g, ok, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "security", "cephx", "daemon", "keyGeneration"); ok {
		c.SpecKeyGeneration = toInt(g)
	}
	c.Phase, _, _ = unstructured.NestedString(u.Object, "status", "phase")
	c.Message, _, _ = unstructured.NestedString(u.Object, "status", "message")
	c.RunningVersion, _, _ = unstructured.NestedString(u.Object, "status", "version", "version")
	if m, ok, _ := unstructured.NestedMap(u.Object, "status", "cephx"); ok {
		c.Cephx = map[string]snapshot.Cephx{}
		for k, v := range m {
			if vm, ok := v.(map[string]any); ok {
				c.Cephx[k] = cephxOf(vm)
			}
		}
	}
	return c
}

// encryptedSpec reports encrypted OSDs asked for in the spec: storage.config
// (and per-node config) encryptedDevice, or an encrypted storageClassDeviceSet.
func encryptedSpec(u *unstructured.Unstructured) bool {
	truthy := func(v any) bool {
		switch x := v.(type) {
		case bool:
			return x
		case string:
			return x == "true"
		}
		return false
	}
	if v, ok, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "storage", "config", "encryptedDevice"); ok && truthy(v) {
		return true
	}
	if nodes, ok, _ := unstructured.NestedSlice(u.Object, "spec", "storage", "nodes"); ok {
		for _, n := range nodes {
			if nm, ok := n.(map[string]any); ok {
				if v, ok, _ := unstructured.NestedFieldNoCopy(nm, "config", "encryptedDevice"); ok && truthy(v) {
					return true
				}
			}
		}
	}
	if sets, ok, _ := unstructured.NestedSlice(u.Object, "spec", "storage", "storageClassDeviceSets"); ok {
		for _, x := range sets {
			if m, ok := x.(map[string]any); ok && truthy(m["encrypted"]) {
				return true
			}
		}
	}
	return false
}

func childOf(u *unstructured.Unstructured) snapshot.Child {
	ch := snapshot.Child{Kind: u.GetKind(), Name: u.GetName()}
	ch.Phase, _, _ = unstructured.NestedString(u.Object, "status", "phase")
	if m, ok, _ := unstructured.NestedMap(u.Object, "status", "cephx", "daemon"); ok {
		ch.Daemon = cephxOf(m)
	}
	return ch
}

func cephxOf(m map[string]any) snapshot.Cephx {
	x := snapshot.Cephx{KeyGeneration: toInt(m["keyGeneration"])}
	x.KeyType, _ = m["keyType"].(string)
	x.KeyCephVersion, _ = m["keyCephVersion"].(string)
	return x
}

func toInt(v any) int {
	switch n := v.(type) {
	case int64:
		return int(n)
	case int:
		return n
	case float64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	}
	return 0
}

func operatorOf(d *appsv1.Deployment) snapshot.Operator {
	o := snapshot.Operator{Namespace: d.Namespace, Name: d.Name, UID: string(d.UID), ReadyReplicas: d.Status.ReadyReplicas, Owner: OwnerOf(d.Labels, d.Annotations)}
	o.RunLock = d.Annotations[RunAnnotation]
	_, o.PauseRequested = d.Annotations[PauseAnnotation]
	if d.Spec.Replicas != nil {
		o.Replicas = *d.Spec.Replicas
	}
	for _, ctr := range d.Spec.Template.Spec.Containers {
		if ctr.Name == "rook-ceph-operator" || o.Image == "" {
			o.Image = ctr.Image
		}
	}
	if v, err := strconv.Atoi(d.Annotations[PausedReplicasAnnotation]); err == nil {
		o.PausedReplicas = int32(v)
	}
	return o
}

// OwnerOf works out what manages an object from its labels and annotations.
// GitOps owners take precedence: Flux's helm-controller also leaves Helm's marks.
func OwnerOf(labels, ann map[string]string) snapshot.Owner {
	switch {
	case labels["helm.toolkit.fluxcd.io/name"] != "" || labels["kustomize.toolkit.fluxcd.io/name"] != "":
		return snapshot.Owner{Kind: "Flux", Release: labels["helm.toolkit.fluxcd.io/name"] + labels["kustomize.toolkit.fluxcd.io/name"]}
	case ann["argocd.argoproj.io/tracking-id"] != "" || labels["argocd.argoproj.io/instance"] != "":
		return snapshot.Owner{Kind: "ArgoCD", Release: labels["argocd.argoproj.io/instance"]}
	case ann["meta.helm.sh/release-name"] != "":
		return snapshot.Owner{Kind: "Helm", Release: ann["meta.helm.sh/release-name"], Namespace: ann["meta.helm.sh/release-namespace"]}
	}
	return snapshot.Owner{}
}

// Ceph runs a ceph command in a ready toolbox pod and returns its stdout. A
// non-zero exit, or no ready toolbox, is an error: callers must never read a
// failed command as "no problems".
func (c *Client) Ceph(ctx context.Context, args ...string) ([]byte, error) {
	pods, err := c.Kube.CoreV1().Pods(c.T.Namespace).List(ctx, metav1.ListOptions{LabelSelector: c.T.ToolboxSelector})
	if err != nil {
		return nil, fmt.Errorf("list toolbox pods: %w", err)
	}
	var pod *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning && ready(p) {
			pod = p
			break
		}
	}
	if pod == nil {
		return nil, fmt.Errorf("no ready toolbox pod (%s) in %s", c.T.ToolboxSelector, c.T.Namespace)
	}
	cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	cmd := append([]string{"ceph", "--connect-timeout", "20"}, args...)
	req := c.Kube.CoreV1().RESTClient().Post().Resource("pods").Namespace(pod.Namespace).Name(pod.Name).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: pod.Spec.Containers[0].Name, Command: cmd, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	ex, err := remotecommand.NewSPDYExecutor(c.Config, "POST", req.URL())
	if err != nil {
		return nil, err
	}
	var stdout, stderr bytes.Buffer
	if err := ex.StreamWithContext(cctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr}); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if i := strings.LastIndex(msg, "\n"); i >= 0 {
			msg = msg[i+1:]
		}
		return nil, fmt.Errorf("ceph %s in %s: %v: %s", strings.Join(args, " "), pod.Name, err, msg)
	}
	return stdout.Bytes(), nil
}

func ready(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// Lock takes rookguard's lock for runID on the CephCluster and the operator
// Deployment (a shared operator serves several clusters). Taking a lock the
// run already holds succeeds. It returns ErrLocked when another run holds either.
func (c *Client) Lock(ctx context.Context, runID string) error {
	cc, err := c.CephCluster(ctx)
	if err != nil {
		return err
	}
	if err := c.lockObject(ctx, cc, runID); err != nil {
		return err
	}
	d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	switch holder := d.Annotations[RunAnnotation]; {
	case holder == runID:
		return nil
	case holder != "":
		_ = c.unlockCluster(ctx, runID)
		return fmt.Errorf("%w (operator %s/%s: %s)", ErrLocked, d.Namespace, d.Name, holder)
	}
	if d.Annotations == nil {
		d.Annotations = map[string]string{}
	}
	d.Annotations[RunAnnotation] = runID
	if _, err := c.Kube.AppsV1().Deployments(d.Namespace).Update(ctx, d, metav1.UpdateOptions{FieldManager: "rookguard"}); err != nil {
		_ = c.unlockCluster(ctx, runID)
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w (operator changed while locking; retry)", ErrLocked)
		}
		return err
	}
	return nil
}

func (c *Client) lockObject(ctx context.Context, cc *unstructured.Unstructured, runID string) error {
	ann := cc.GetAnnotations()
	switch holder := ann[RunAnnotation]; {
	case holder == runID:
		return nil
	case holder != "":
		return fmt.Errorf("%w (CephCluster %s/%s: %s)", ErrLocked, cc.GetNamespace(), cc.GetName(), holder)
	}
	if ann == nil {
		ann = map[string]string{}
	}
	ann[RunAnnotation] = runID
	cc.SetAnnotations(ann)
	// Update carries the resourceVersion read above, so two runs cannot both win.
	if _, err := c.Dyn.Resource(CephClusterGVR).Namespace(cc.GetNamespace()).Update(ctx, cc, metav1.UpdateOptions{FieldManager: "rookguard"}); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%w (CephCluster changed while locking; retry)", ErrLocked)
		}
		return err
	}
	return nil
}

// Unlock releases the lock if runID holds it; force releases any holder.
func (c *Client) Unlock(ctx context.Context, runID string, force bool) error {
	if err := c.unlockClusterIf(ctx, runID, force); err != nil {
		return err
	}
	d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if h := d.Annotations[RunAnnotation]; h != "" && (force || h == runID) {
		patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, RunAnnotation)
		_, err = c.Kube.AppsV1().Deployments(d.Namespace).Patch(ctx, d.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	}
	return err
}

func (c *Client) unlockCluster(ctx context.Context, runID string) error {
	return c.unlockClusterIf(ctx, runID, false)
}

func (c *Client) unlockClusterIf(ctx context.Context, runID string, force bool) error {
	cc, err := c.CephCluster(ctx)
	if err != nil {
		return err
	}
	if h := cc.GetAnnotations()[RunAnnotation]; h != "" && (force || h == runID) {
		patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, RunAnnotation)
		_, err = c.Dyn.Resource(CephClusterGVR).Namespace(cc.GetNamespace()).Patch(ctx, cc.GetName(), types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	}
	return err
}

// SetToolboxImage moves the toolbox to image, for clusters whose toolbox is
// not in a Helm release rookguard upgrades.
func (c *Client) SetToolboxImage(ctx context.Context, image string) error {
	d, err := c.Kube.AppsV1().Deployments(c.T.Namespace).Get(ctx, c.T.ToolboxName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil || len(d.Spec.Template.Spec.Containers) == 0 || d.Spec.Template.Spec.Containers[0].Image == image {
		return err
	}
	patch := fmt.Sprintf(`[{"op":"replace","path":"/spec/template/spec/containers/0/image","value":%q}]`, image)
	_, err = c.Kube.AppsV1().Deployments(c.T.Namespace).Patch(ctx, c.T.ToolboxName, types.JSONPatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// RestartToolbox rolls the toolbox Deployment, which picks up a rotated admin key.
func (c *Client) RestartToolbox(ctx context.Context) error {
	patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"rookguard.io/restartedAt":%q}}}}}`, time.Now().UTC().Format(time.RFC3339))
	_, err := c.Kube.AppsV1().Deployments(c.T.Namespace).Patch(ctx, c.T.ToolboxName, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// PatchCephCluster merge-patches the CephCluster spec.
func (c *Client) PatchCephCluster(ctx context.Context, spec map[string]any) error {
	cc, err := c.CephCluster(ctx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{"spec": spec})
	if err != nil {
		return err
	}
	_, err = c.Dyn.Resource(CephClusterGVR).Namespace(cc.GetNamespace()).Patch(ctx, cc.GetName(), types.MergePatchType, body, metav1.PatchOptions{FieldManager: "rookguard"})
	return err
}

// Pause scales the operator to 0, recording its replicas so Resume can
// restore them. Rook starts no further daemon restarts while it is down;
// nothing already done is undone.
func (c *Client) Pause(ctx context.Context) error {
	d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if _, ok := d.Annotations[PausedReplicasAnnotation]; ok {
		if d.Spec.Replicas != nil && *d.Spec.Replicas == 0 {
			return nil // already held
		}
		// Paused by us but scaled up since: hold it again, keeping the record.
		_, err = c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Patch(ctx, c.T.OperatorName, types.StrategicMergePatchType, []byte(`{"spec":{"replicas":0}}`), metav1.PatchOptions{})
		return err
	}
	replicas := int32(1)
	if d.Spec.Replicas != nil && *d.Spec.Replicas > 0 {
		replicas = *d.Spec.Replicas
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:"%d"}},"spec":{"replicas":0}}`, PausedReplicasAnnotation, replicas)
	_, err = c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Patch(ctx, c.T.OperatorName, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// Resume restores the replicas recorded by Pause. It does nothing if the
// operator was not paused by rookguard.
func (c *Client) Resume(ctx context.Context) error {
	d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	v, ok := d.Annotations[PausedReplicasAnnotation]
	if !ok {
		return nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		n = 1
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}},"spec":{"replicas":%d}}`, PausedReplicasAnnotation, n)
	_, err = c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Patch(ctx, c.T.OperatorName, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// WaitOperator waits until the operator Deployment has want ready replicas
// (0 means no pods at all) on the given image tag, if one is given.
func (c *Client) WaitOperator(ctx context.Context, want int32, imageSuffix string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
		if err == nil {
			op := operatorOf(d)
			pods, perr := c.Kube.CoreV1().Pods(c.T.OperatorNamespace).List(ctx, metav1.ListOptions{LabelSelector: "app=rook-ceph-operator"})
			imageOK := imageSuffix == "" || strings.HasSuffix(strings.SplitN(op.Image, "@", 2)[0], ":"+imageSuffix)
			if perr == nil && imageOK && d.Status.ObservedGeneration >= d.Generation {
				if want == 0 && op.Replicas == 0 && len(pods.Items) == 0 {
					return nil
				}
				if want > 0 && op.ReadyReplicas >= want && d.Status.UpdatedReplicas >= want {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("operator did not reach %d ready replicas on %q within %s", want, imageSuffix, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}
