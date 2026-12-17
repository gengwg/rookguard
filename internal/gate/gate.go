// Package gate decides, from a snapshot, whether a storage upgrade may start,
// whether a running one must be paused, and whether it has finished.
// Every decision is a pure function of its inputs.
package gate

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gengwg/rookguard/internal/snapshot"
	"github.com/gengwg/rookguard/internal/version"
)

// Gates are the thresholds a platform team sets per cluster.
type Gates struct {
	// AllowedErrChecks may be HEALTH_ERR at the start and during the run.
	AllowedErrChecks []string `json:"allowedErrChecks,omitempty"`
	// BlockingWarnChecks stop a start even though they are only HEALTH_WARN.
	BlockingWarnChecks []string `json:"blockingWarnChecks,omitempty"`
	// AllowEncryptedOSDs lets a key rotation start on a cluster with
	// encrypted OSDs (Rook issue 18282: rotation can break their activation).
	AllowEncryptedOSDs bool `json:"allowEncryptedOSDs,omitempty"`
	// Breaker thresholds during the rolling restart. Nil takes the default;
	// zero is a real limit.
	MaxOSDsDown            *int          `json:"maxOSDsDown,omitempty"`
	MaxPGsNotActivePercent *float64      `json:"maxPGsNotActivePercent,omitempty"`
	SustainedFor           time.Duration `json:"sustainedFor,omitempty"`
	// FSDegradedFor is how long a degraded CephFS (FS_DEGRADED, MDS_ALL_DOWN)
	// may last; an MDS failover degrades it for seconds, a stuck replay for good.
	FSDegradedFor time.Duration `json:"fsDegradedFor,omitempty"`
	// CSIServiceAccountPrefix is the rook-ceph chart's csiServiceAccountPrefix
	// (ceph-csi-operator's CSI_SERVICE_ACCOUNT_PREFIX), which names the CSI
	// plugin ServiceAccounts on Rook 1.20 and later.
	CSIServiceAccountPrefix string `json:"csiServiceAccountPrefix,omitempty"`
}

// Int and Float return pointers for the breaker thresholds.
func Int(n int) *int           { return &n }
func Float(f float64) *float64 { return &f }

// Defaults returns the gates used when a field is unset.
func Defaults() Gates {
	return Gates{
		AllowedErrChecks: []string{"AUTH_INSECURE_SERVICE_KEY_TYPE", "AUTH_INSECURE_SERVICE_TICKETS"},
		BlockingWarnChecks: []string{
			"MON_DOWN", "MON_CLOCK_SKEW", "MGR_DOWN", "OSD_DOWN", "OSD_HOST_DOWN", "OSD_NEARFULL",
			"OSD_BACKFILLFULL", "OSD_FULL", "POOL_NEARFULL", "POOL_FULL", "PG_AVAILABILITY",
			"PG_DEGRADED", "SLOW_OPS", "MDS_ALL_DOWN", "FS_DEGRADED", "OSDMAP_FLAGS",
		},
		MaxOSDsDown:            Int(30),
		MaxPGsNotActivePercent: Float(2),
		SustainedFor:           15 * time.Minute,
		FSDegradedFor:          10 * time.Minute,
	}
}

// WithDefaults fills unset fields from Defaults.
func (g Gates) WithDefaults() Gates {
	d := Defaults()
	if g.AllowedErrChecks == nil {
		g.AllowedErrChecks = d.AllowedErrChecks
	}
	if g.BlockingWarnChecks == nil {
		g.BlockingWarnChecks = d.BlockingWarnChecks
	}
	if g.MaxOSDsDown == nil {
		g.MaxOSDsDown = d.MaxOSDsDown
	}
	if g.MaxPGsNotActivePercent == nil {
		g.MaxPGsNotActivePercent = d.MaxPGsNotActivePercent
	}
	if g.SustainedFor == 0 {
		g.SustainedFor = d.SustainedFor
	}
	if g.FSDegradedFor == 0 {
		g.FSDegradedFor = d.FSDegradedFor
	}
	return g
}

// Target is what the upgrade should reach.
type Target struct {
	CephImage        string `json:"cephImage,omitempty"`
	RookVersion      string `json:"rookVersion,omitempty"`
	RotateDaemonKeys bool   `json:"rotateDaemonKeys,omitempty"`
	// KeyGeneration is the daemon key generation to reach; set by the plan.
	KeyGeneration int `json:"keyGeneration,omitempty"`
}

// Verdict of one gate.
type Verdict string

const (
	Pass   Verdict = "Pass"
	Wait   Verdict = "Wait"   // may pass later without anyone changing the request
	Reject Verdict = "Reject" // will not pass for this request
)

// Finding is one gate's result. Gate names the gate; Reason, set only when
// the gate does not pass, is a stable CamelCase identifier for the problem.
type Finding struct {
	Gate    string  `json:"gate"`
	Reason  string  `json:"reason,omitempty"`
	Verdict Verdict `json:"verdict"`
	Message string  `json:"message"`
}

func finding(gateName, reason string, v Verdict, msg string) Finding {
	if v == Pass {
		reason = ""
	}
	return Finding{Gate: gateName, Reason: reason, Verdict: v, Message: msg}
}

// Options change what preflight accepts.
type Options struct {
	// AllowGitOpsDrift lets rookguard change objects a GitOps controller owns.
	AllowGitOpsDrift bool
	// RunID is the run asking; a lock it already holds does not block it.
	RunID string
}

// Preflight returns one finding per gate. The upgrade may start only when
// every finding passes.
func Preflight(s snapshot.Snapshot, t Target, g Gates, o Options) []Finding {
	g = g.WithDefaults()
	var out []Finding
	add := func(gateName, reason string, v Verdict, format string, a ...any) {
		out = append(out, finding(gateName, reason, v, fmt.Sprintf(format, a...)))
	}

	// Structural gates first: these do not change by waiting.
	out = append(out, versionGates(s, t, g)...)
	if (s.EncryptedOSDs > 0 || s.Cluster.EncryptedSpec) && t.RotateDaemonKeys && !g.AllowEncryptedOSDs {
		add("EncryptedOSDs", "EncryptedOSDs", Reject, "encrypted OSDs (%d running, spec encrypted: %v): daemon key rotation can break their activation (Rook issue 18282); set allowEncryptedOSDs once your Rook version has the fix", s.EncryptedOSDs, s.Cluster.EncryptedSpec)
	} else {
		add("EncryptedOSDs", "EncryptedOSDs", Pass, "no encrypted OSDs at risk")
	}
	var unsafe []string
	if s.Cluster.SkipUpgradeChecks {
		unsafe = append(unsafe, "skipUpgradeChecks")
	}
	if s.Cluster.ContinueUpgradeAfterChecksEvenIfNotHealthy {
		unsafe = append(unsafe, "continueUpgradeAfterChecksEvenIfNotHealthy")
	}
	if len(unsafe) > 0 {
		add("UpgradeChecks", "UnsafeUpgradeChecks", Reject, "the CephCluster sets %s, which lets Rook upgrade daemons past its own health checks; unset it first", strings.Join(unsafe, " and "))
	} else {
		add("UpgradeChecks", "UnsafeUpgradeChecks", Pass, "Rook's own upgrade checks are on")
	}
	out = append(out, ownerGates(s, t, o)...)

	for _, l := range []struct{ what, holder string }{{"CephCluster", s.Cluster.RunLock}, {"operator", s.Operator.RunLock}} {
		if l.holder != "" && l.holder != o.RunID {
			add("RunLock", "RunInProgress", Wait, "run %s holds the %s; `rookguard unlock` releases a lock a dead run left", l.holder, l.what)
		}
	}

	// Health gates.
	if s.Ceph == nil {
		add("CephReadable", "CephUnreadable", Wait, "cannot read ceph status: %s", s.CephErr)
		return out
	}
	c := s.Ceph
	if bad := subtract(c.CheckNames("HEALTH_ERR"), g.AllowedErrChecks); len(bad) > 0 {
		add("CephHealth", "CephUnhealthy", Wait, "HEALTH_ERR checks outside the allow list: %s", strings.Join(bad, ", "))
	} else {
		add("CephHealth", "CephUnhealthy", Pass, "no unexpected HEALTH_ERR checks")
	}
	if bad := intersect(c.CheckNames("HEALTH_WARN"), g.BlockingWarnChecks); len(bad) > 0 {
		add("CephWarnings", "CephWarnings", Wait, "blocking warnings: %s", strings.Join(bad, ", "))
	} else {
		add("CephWarnings", "CephWarnings", Pass, "no blocking warnings")
	}
	if c.OSDsDown() > 0 || c.OSDsOut() > 0 {
		add("OSDsUpIn", "OSDsNotUpIn", Wait, "%d OSDs down, %d out, of %d", c.OSDsDown(), c.OSDsOut(), c.OSDMap.NumOSDs)
	} else {
		add("OSDsUpIn", "OSDsNotUpIn", Pass, "all %d OSDs up and in", c.OSDMap.NumOSDs)
	}
	if n := c.PGsNotClean(); n > 0 {
		add("PGsClean", "PGsNotClean", Wait, "%d of %d PGs not active+clean", n, c.PGMap.NumPGs)
	} else {
		add("PGsClean", "PGsNotClean", Pass, "all %d PGs active+clean", c.PGMap.NumPGs)
	}
	if !c.QuorumFull() {
		add("MonQuorum", "MonQuorum", Wait, "%d of %d monitors in quorum", len(c.QuorumNames), c.MonMap.NumMons)
	} else {
		add("MonQuorum", "MonQuorum", Pass, "all %d monitors in quorum", c.MonMap.NumMons)
	}

	// Rook state.
	if s.Cluster.Phase != "Ready" {
		add("ClusterReady", "ClusterNotReady", Wait, "CephCluster phase is %q (%s)", s.Cluster.Phase, s.Cluster.Message)
	} else {
		add("ClusterReady", "ClusterNotReady", Pass, "CephCluster Ready")
	}
	// The run only ends once every child is Ready, so one that is not yet
	// would leave it waiting out its deadline.
	var notReady []string
	for _, ch := range s.Children {
		if ch.Phase != "" && ch.Phase != "Ready" {
			notReady = append(notReady, fmt.Sprintf("%s %s (%s)", ch.Kind, ch.Name, ch.Phase))
		}
	}
	if len(notReady) > 0 {
		add("ChildrenReady", "ChildNotReady", Wait, "not Ready: %s", strings.Join(notReady, ", "))
	} else {
		add("ChildrenReady", "ChildNotReady", Pass, "%d filesystems, object stores and NFS servers Ready", len(s.Children))
	}
	if s.Operator.ReadyReplicas < 1 {
		add("OperatorReady", "OperatorNotReady", Wait, "Rook operator has %d ready replicas", s.Operator.ReadyReplicas)
	} else {
		add("OperatorReady", "OperatorNotReady", Pass, "Rook operator ready")
	}
	var cordoned []string
	for _, n := range s.StorageNodes {
		if n.Unschedulable {
			cordoned = append(cordoned, n.Name)
		}
	}
	if len(cordoned) > 0 {
		add("StorageNodesSchedulable", "StorageNodeCordoned", Wait, "storage nodes cordoned (Rook skips their daemons, so keys cannot rotate): %s", strings.Join(cordoned, ", "))
	} else {
		add("StorageNodesSchedulable", "StorageNodeCordoned", Pass, "no storage node cordoned")
	}
	if len(s.DoNotReconcile) > 0 {
		add("DoNotReconcile", "DoNotReconcile", Wait, "daemons labelled ceph.rook.io/do-not-reconcile: %s", strings.Join(s.DoNotReconcile, ", "))
	} else {
		add("DoNotReconcile", "DoNotReconcile", Pass, "no daemon excluded from reconcile")
	}
	return out
}

func versionGates(s snapshot.Snapshot, t Target, g Gates) []Finding {
	var out []Finding
	add := func(gateName, reason string, v Verdict, format string, a ...any) {
		out = append(out, finding(gateName, reason, v, fmt.Sprintf(format, a...)))
	}
	curRook, err := version.FromImage(s.Operator.Image)
	if err != nil {
		add("RookVersion", "RookVersionUnknown", Reject, "cannot read the Rook operator version: %v", err)
		return out
	}
	targetRook := curRook
	if t.RookVersion != "" {
		v, err := version.Parse(t.RookVersion)
		if err != nil {
			add("Target", "InvalidTarget", Reject, "rookVersion: %v", err)
			return out
		}
		targetRook = v
	}
	if !version.RookUpgradeAllowed(curRook, targetRook) {
		add("RookUpgradePath", "RookUpgradeNotAllowed", Reject, "Rook %s to %s: Rook upgrades one minor at a time and never downgrades", curRook, targetRook)
	} else {
		add("RookUpgradePath", "RookUpgradeNotAllowed", Pass, "Rook %s to %s", curRook, targetRook)
	}

	curCeph, err := version.FromImage(s.Cluster.Image)
	if err != nil {
		add("CephVersion", "CephVersionUnknown", Reject, "cannot read the CephCluster image version: %v", err)
		return out
	}
	targetCeph := curCeph
	if t.CephImage != "" {
		v, err := version.FromImage(t.CephImage)
		if err != nil {
			add("Target", "InvalidTarget", Reject, "cephImage: %v", err)
			return out
		}
		targetCeph = v
	}
	if targetCeph.Less(curCeph) {
		add("CephVersion", "CephDowngrade", Reject, "Ceph %s to %s is a downgrade", curCeph, targetCeph)
	} else {
		add("CephVersion", "CephDowngrade", Pass, "Ceph %s to %s", curCeph, targetCeph)
	}

	if t.RotateDaemonKeys {
		switch {
		case !version.CephSupportsRotation(targetCeph):
			add("RotationSupport", "RotationUnsupported", Reject, "Ceph %s has no AES256K key type (needs 19.2.6+ or 20.2.4+)", targetCeph)
		case !version.RookSupportsRotation(targetRook):
			add("RotationSupport", "RotationUnsupported", Reject, "Rook %s cannot rotate to AES256K (needs 1.19.10+ or 1.20.6+)", targetRook)
		default:
			add("RotationSupport", "RotationUnsupported", Pass, "Rook %s and Ceph %s support AES256K rotation", targetRook, targetCeph)
		}
	}

	if spec := s.Cluster.SpecKeyGeneration; t.RotateDaemonKeys && s.Cluster.SpecRotationPolicy == "KeyGeneration" && spec > 0 {
		// Starting on top of an unfinished rotation bumps the generation
		// again past daemons that never reached the last one.
		var behind []string
		for _, k := range []string{"mon", "mgr", "osd", "admin"} {
			if g := s.Cluster.Cephx[k].KeyGeneration; g < spec {
				behind = append(behind, fmt.Sprintf("%s at %d", k, g))
			}
		}
		for _, ch := range s.Children {
			if ch.Daemon.KeyGeneration < spec {
				behind = append(behind, fmt.Sprintf("%s %s at %d", ch.Kind, ch.Name, ch.Daemon.KeyGeneration))
			}
		}
		if len(behind) > 0 {
			add("PreviousRotation", "PreviousRotationUnfinished", Wait, "the CephCluster asks for key generation %d but %s; let that rotation finish first", spec, strings.Join(behind, ", "))
		}
	}
	if !t.RotateDaemonKeys && !version.CephSupportsRotation(curCeph) && version.CephSupportsRotation(targetCeph) {
		add("RotationSupport", "RotationRequired", Reject, "Ceph %s to %s crosses into AES256K: the auth checks are HEALTH_ERR until the daemon keys rotate, so ask for rotateDaemonKeys too", curCeph, targetCeph)
	}
	if t.RotateDaemonKeys && s.ToolboxImage != "" {
		// The toolbox moves with a Ceph image change; otherwise it keeps its own.
		tb, err := version.FromImage(s.ToolboxImage)
		if t.CephImage != "" {
			tb, err = targetCeph, nil
		}
		if err == nil && !version.CephSupportsRotation(tb) {
			add("ToolboxCeph", "ToolboxTooOld", Reject, "the toolbox runs Ceph %s, which cannot authenticate once the admin key is AES256K; move it to 19.2.6+ or 20.2.4+", tb)
		}
	}

	if f, ok := csiGate(s, targetRook, g.CSIServiceAccountPrefix); ok {
		out = append(out, f)
	}

	if targetRook == curRook && targetCeph == curCeph && !t.RotateDaemonKeys {
		add("Target", "NothingToDo", Reject, "cluster is already at Rook %s and Ceph %s, and no key rotation was asked for", curRook, curCeph)
	}
	return out
}

// csiGate checks, for a target of Rook 1.20 or later, that every CSI driver
// in use has its plugin ServiceAccounts. Without them the plugin pods are
// refused at admission: existing mounts keep working, but no volume
// provisions or mounts on a new node, and from a 1.19 start Rook has already
// removed its own CSI pods.
func csiGate(s snapshot.Snapshot, targetRook version.V, prefix string) (Finding, bool) {
	if targetRook.Less(version.V{Major: 1, Minor: 20}) {
		return Finding{}, false
	}
	if len(s.CSI.Drivers) == 0 {
		return finding("CSIServiceAccounts", "", Pass, "no CSI driver found (no StorageClass, plugin DaemonSet or Driver), so the plugin ServiceAccount check was skipped"), true
	}
	have := map[string]bool{}
	for _, n := range s.CSI.ServiceAccounts {
		have[n] = true
	}
	var missing []string
	for _, d := range s.CSI.Drivers {
		for _, plugin := range []string{d + "-ctrlplugin", d + "-nodeplugin"} {
			n := s.CSI.DriverServiceAccounts[plugin]
			if n == "" {
				n = prefix + plugin + "-sa"
			}
			if !have[n] {
				missing = append(missing, n)
			}
		}
	}
	if len(missing) > 0 {
		return finding("CSIServiceAccounts", "CSIServiceAccountsMissing", Reject, fmt.Sprintf("Rook %s runs the %s CSI plugins under ServiceAccounts that the Rook 1.20 chart does not create; create %s in %s with their RBAC first, or no volume will provision or mount", targetRook, strings.Join(s.CSI.Drivers, " and "), strings.Join(missing, ", "), s.Operator.Namespace)), true
	}
	return finding("CSIServiceAccounts", "", Pass, fmt.Sprintf("CSI plugin ServiceAccounts present for %s", strings.Join(s.CSI.Drivers, ", "))), true
}

func ownerGates(s snapshot.Snapshot, t Target, o Options) []Finding {
	var out []Finding
	if s.Cluster.Owner.GitOps() && !o.AllowGitOpsDrift {
		out = append(out, finding("Ownership", "GitOpsManaged", Reject, fmt.Sprintf("the CephCluster is managed by %s, which would revert the change; make it in git (see `rookguard plan`)", s.Cluster.Owner.Kind)))
	}
	if s.Operator.Owner.GitOps() && !o.AllowGitOpsDrift {
		out = append(out, finding("Ownership", "GitOpsManaged", Reject, fmt.Sprintf("the Rook operator is managed by %s, whose self-heal would undo a pause", s.Operator.Owner.Kind)))
	}
	if t.RookVersion != "" && s.Operator.Owner.Kind != "Helm" {
		out = append(out, finding("Ownership", "RookUpgradeNeedsHelm", Reject, "a Rook version change is applied through the operator's Helm release; this operator is not Helm-managed"))
	}
	if len(out) == 0 {
		out = append(out, finding("Ownership", "", Pass, fmt.Sprintf("cluster: %s, operator: %s", kindOr(s.Cluster.Owner), kindOr(s.Operator.Owner))))
	}
	return out
}

func kindOr(o snapshot.Owner) string {
	if o.Kind == "" {
		return "applied directly"
	}
	return o.Kind + " " + o.Release
}

// Allowed reports whether every finding passed.
func Allowed(fs []Finding) bool {
	for _, f := range fs {
		if f.Verdict != Pass {
			return false
		}
	}
	return true
}

// Worst returns the first Reject, else the first Wait, else nil.
func Worst(fs []Finding) *Finding {
	for i := range fs {
		if fs[i].Verdict == Reject {
			return &fs[i]
		}
	}
	for i := range fs {
		if fs[i].Verdict == Wait {
			return &fs[i]
		}
	}
	return nil
}

func subtract(a, b []string) []string {
	var out []string
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}

func intersect(a, b []string) []string {
	var out []string
	for _, x := range a {
		if slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}
