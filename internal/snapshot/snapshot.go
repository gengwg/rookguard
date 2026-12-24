// Package snapshot holds what rookguard reads from a cluster at one moment.
// It is plain data so the gates can be tested without a cluster.
package snapshot

import (
	"time"

	"github.com/gengwg/rookguard/internal/ceph"
)

// Owner says what manages an object, which decides how rookguard may change it.
type Owner struct {
	// Kind is "Helm", "Flux", "ArgoCD" or "" (applied directly).
	Kind      string `json:"kind,omitempty"`
	Release   string `json:"release,omitempty"`
	Namespace string `json:"namespace,omitempty"`
}

// GitOps reports whether a GitOps controller would revert a change rookguard makes.
func (o Owner) GitOps() bool { return o.Kind == "Flux" || o.Kind == "ArgoCD" }

// Cephx is one entry of a CephCluster's (or child's) status.cephx.
type Cephx struct {
	KeyGeneration  int    `json:"keyGeneration,omitempty"`
	KeyType        string `json:"keyType,omitempty"`
	KeyCephVersion string `json:"keyCephVersion,omitempty"`
}

// Child is a CephFilesystem, CephObjectStore or similar with its own daemon keys.
type Child struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Phase  string `json:"phase,omitempty"`
	Daemon Cephx  `json:"daemon"`
}

// Cluster is the CephCluster.
type Cluster struct {
	Namespace          string           `json:"namespace"`
	Name               string           `json:"name"`
	Phase              string           `json:"phase,omitempty"`
	Message            string           `json:"message,omitempty"`
	Image              string           `json:"image,omitempty"`
	RunningVersion     string           `json:"runningVersion,omitempty"`
	SpecRotationPolicy string           `json:"specRotationPolicy,omitempty"`
	SpecKeyGeneration  int              `json:"specKeyGeneration,omitempty"`
	Cephx              map[string]Cephx `json:"cephx,omitempty"`
	Owner              Owner            `json:"owner"`
	// UID identifies the CephCluster across names.
	UID string `json:"uid,omitempty"`
	// RunLock is the run ID holding rookguard's lock on this cluster.
	RunLock string `json:"runLock,omitempty"`
	// EncryptedSpec is true when the spec asks for encrypted OSDs.
	EncryptedSpec bool `json:"encryptedSpec,omitempty"`
	// SkipUpgradeChecks and ContinueUpgradeAfterChecksEvenIfNotHealthy let
	// Rook upgrade daemons past its own health checks.
	SkipUpgradeChecks                          bool `json:"skipUpgradeChecks,omitempty"`
	ContinueUpgradeAfterChecksEvenIfNotHealthy bool `json:"continueUpgradeAfterChecksEvenIfNotHealthy,omitempty"`
}

// Operator is the Rook operator Deployment.
type Operator struct {
	Namespace     string `json:"namespace"`
	Name          string `json:"name"`
	Image         string `json:"image,omitempty"`
	Replicas      int32  `json:"replicas"`
	ReadyReplicas int32  `json:"readyReplicas"`
	// PausedReplicas is set when rookguard scaled the operator to 0 to pause.
	PausedReplicas int32 `json:"pausedReplicas,omitempty"`
	// PauseRequested is set when a person asked for a pause on the operator
	// itself (rookguard pause); every run honours it.
	PauseRequested bool   `json:"pauseRequested,omitempty"`
	RunLock        string `json:"runLock,omitempty"`
	UID            string `json:"uid,omitempty"`
	Owner          Owner  `json:"owner"`
}

// Node is a node that runs Ceph daemons.
type Node struct {
	Name          string `json:"name"`
	Unschedulable bool   `json:"unschedulable,omitempty"`
}

// Daemon is one Ceph daemon Deployment, with the versions Rook labelled it with
// when it last updated it.
type Daemon struct {
	Name        string `json:"name"`
	RookVersion string `json:"rookVersion,omitempty"`
	CephVersion string `json:"cephVersion,omitempty"`
	// OldPods is true while pods from before the last update may still run.
	OldPods bool `json:"oldPods,omitempty"`
}

// CSI is what the CSI drivers of Rook 1.20 and later need from the cluster.
// From 1.20 ceph-csi-operator runs the plugins under ServiceAccounts that
// neither the operator nor the rook-ceph chart creates.
type CSI struct {
	// Drivers are the driver types ("rbd", "cephfs") that a StorageClass
	// provisions with through this operator.
	Drivers []string `json:"drivers,omitempty"`
	// ServiceAccounts are the ServiceAccounts in the operator namespace.
	ServiceAccounts []string `json:"serviceAccounts,omitempty"`
	// DriverServiceAccounts are names Driver objects set explicitly, keyed by
	// plugin ("rbd-ctrlplugin", "cephfs-nodeplugin").
	DriverServiceAccounts map[string]string `json:"driverServiceAccounts,omitempty"`
}

// Snapshot is the cluster as read at Time.
type Snapshot struct {
	Time     time.Time    `json:"time"`
	Ceph     *ceph.Status `json:"-"`
	CephErr  string       `json:"cephErr,omitempty"`
	Cluster  Cluster      `json:"cluster"`
	Children []Child      `json:"children,omitempty"`
	Operator Operator     `json:"operator"`
	Daemons  []Daemon     `json:"daemons,omitempty"`
	// StorageNodes are the nodes running mon, mgr, OSD or MDS pods.
	StorageNodes []Node `json:"storageNodes,omitempty"`
	// DoNotReconcile lists daemons carrying ceph.rook.io/do-not-reconcile.
	DoNotReconcile []string `json:"doNotReconcile,omitempty"`
	EncryptedOSDs  int      `json:"encryptedOSDs,omitempty"`
	// ToolboxImage is the toolbox Deployment's image; empty without a toolbox.
	ToolboxImage string `json:"toolboxImage,omitempty"`
	ToolboxOwner Owner  `json:"toolboxOwner"`
	CSI          CSI    `json:"csi"`
}
