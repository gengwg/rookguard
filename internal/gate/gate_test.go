package gate

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gengwg/rookguard/internal/ceph"
	"github.com/gengwg/rookguard/internal/snapshot"
)

func status(t *testing.T, name string) *ceph.Status {
	t.Helper()
	data, err := os.ReadFile("../ceph/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ceph.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	return &s
}

// healthy is a cluster on Rook 1.20.0 and Ceph 19.2.7 with only the two auth
// ERR checks, ready for the rotation.
func healthy(t *testing.T) snapshot.Snapshot {
	return snapshot.Snapshot{
		Time: time.Unix(0, 0),
		Ceph: status(t, "auth-err-clean.json"),
		Cluster: snapshot.Cluster{
			Namespace: "rook-ceph", Name: "rook-ceph", Phase: "Ready",
			Image: "quay.io/ceph/ceph:v19.2.7", RunningVersion: "19.2.7-0",
			Cephx: map[string]snapshot.Cephx{"mon": {KeyGeneration: 1}, "mgr": {KeyGeneration: 1}, "osd": {KeyGeneration: 1}},
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"},
		},
		Operator: snapshot.Operator{
			Image: "docker.io/rook/ceph:v1.20.0", Replicas: 1, ReadyReplicas: 1,
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"},
		},
		StorageNodes: []snapshot.Node{{Name: "storage-1"}},
	}
}

var rotate = Target{RookVersion: "v1.20.10", RotateDaemonKeys: true}

func reasons(fs []Finding, v Verdict) map[string]bool {
	out := map[string]bool{}
	for _, f := range fs {
		if f.Verdict == v {
			out[f.Reason] = true
		}
	}
	return out
}

func TestPreflightPasses(t *testing.T) {
	fs := Preflight(healthy(t), rotate, Gates{}, Options{})
	if !Allowed(fs) {
		t.Fatalf("expected pass, worst: %+v", Worst(fs))
	}
}

func TestPreflightRejects(t *testing.T) {
	cases := map[string]func(*snapshot.Snapshot, *Target){
		"RotationUnsupported": func(s *snapshot.Snapshot, tg *Target) { tg.RookVersion = "" }, // stays on 1.20.0
		"RookUpgradeNotAllowed": func(s *snapshot.Snapshot, tg *Target) {
			s.Operator.Image = "docker.io/rook/ceph:v1.18.7"
		},
		"CephDowngrade":        func(s *snapshot.Snapshot, tg *Target) { tg.CephImage = "quay.io/ceph/ceph:v19.2.3" },
		"EncryptedOSDs":        func(s *snapshot.Snapshot, tg *Target) { s.EncryptedOSDs = 4 },
		"GitOpsManaged":        func(s *snapshot.Snapshot, tg *Target) { s.Cluster.Owner = snapshot.Owner{Kind: "ArgoCD"} },
		"RookUpgradeNeedsHelm": func(s *snapshot.Snapshot, tg *Target) { s.Operator.Owner = snapshot.Owner{} },
		"InvalidTarget":        func(s *snapshot.Snapshot, tg *Target) { tg.CephImage = "quay.io/ceph/ceph" },
	}
	for want, mutate := range cases {
		s, tg := healthy(t), rotate
		mutate(&s, &tg)
		fs := Preflight(s, tg, Gates{}, Options{})
		if !reasons(fs, Reject)[want] {
			t.Errorf("%s: not rejected; findings %+v", want, fs)
		}
	}
}

func TestPreflightWaits(t *testing.T) {
	cases := map[string]func(*snapshot.Snapshot){
		"CephUnreadable":      func(s *snapshot.Snapshot) { s.Ceph, s.CephErr = nil, "errno 13" },
		"OSDsNotUpIn":         func(s *snapshot.Snapshot) { s.Ceph = status(t, "mid-restart.json") },
		"StorageNodeCordoned": func(s *snapshot.Snapshot) { s.StorageNodes[0].Unschedulable = true },
		"DoNotReconcile":      func(s *snapshot.Snapshot) { s.DoNotReconcile = []string{"osd.3"} },
		"ClusterNotReady":     func(s *snapshot.Snapshot) { s.Cluster.Phase = "Progressing" },
		"OperatorNotReady":    func(s *snapshot.Snapshot) { s.Operator.ReadyReplicas = 0 },
		"PreviousRotationUnfinished": func(s *snapshot.Snapshot) {
			s.Cluster.SpecRotationPolicy, s.Cluster.SpecKeyGeneration = "KeyGeneration", 3
		},
		"ChildNotReady": func(s *snapshot.Snapshot) {
			s.Children = []snapshot.Child{{Kind: "CephFilesystem", Name: "fs", Phase: "Progressing"}}
		},
	}
	for want, mutate := range cases {
		s := healthy(t)
		mutate(&s)
		fs := Preflight(s, rotate, Gates{}, Options{})
		if !reasons(fs, Wait)[want] {
			t.Errorf("%s: no wait; findings %+v", want, fs)
		}
		if reasons(fs, Reject)[want] {
			t.Errorf("%s: rejected, should wait", want)
		}
	}
}

func TestCrossingIntoAES256KNeedsRotation(t *testing.T) {
	s := healthy(t)
	s.Cluster.Image = "quay.io/ceph/ceph:v19.2.3"
	fs := Preflight(s, Target{CephImage: "quay.io/ceph/ceph:v19.2.7"}, Gates{}, Options{})
	if !reasons(fs, Reject)["RotationRequired"] {
		t.Fatalf("a Ceph-only upgrade into AES256K was not rejected: %+v", fs)
	}
}

func TestMuteOnlyTheRotationChecks(t *testing.T) {
	s := healthy(t)
	s.Cluster.Message = "refusing to upgrade"
	s.Ceph.Health.Checks["OSD_SCRUB_ERRORS"] = ceph.Check{Severity: "HEALTH_ERR"}
	g := Gates{AllowedErrChecks: []string{"AUTH_INSECURE_SERVICE_KEY_TYPE", "AUTH_INSECURE_SERVICE_TICKETS", "OSD_SCRUB_ERRORS"}}
	if m := StuckOnExpectedErr(s, g); len(m) != 0 {
		t.Fatalf("would mute an allow-listed non-rotation check: %v", m)
	}
}

func TestUnexpectedErrWaits(t *testing.T) {
	s := healthy(t)
	s.Ceph.Health.Checks["OSD_FULL"] = ceph.Check{Severity: "HEALTH_ERR"}
	fs := Preflight(s, rotate, Gates{}, Options{})
	if !reasons(fs, Wait)["CephUnhealthy"] {
		t.Fatalf("unexpected ERR check did not block: %+v", fs)
	}
}

func TestGitOpsOverride(t *testing.T) {
	s := healthy(t)
	s.Cluster.Owner = snapshot.Owner{Kind: "Flux"}
	if !Allowed(Preflight(s, rotate, Gates{}, Options{AllowGitOpsDrift: true})) {
		t.Fatal("override should allow")
	}
}

func TestNothingToDo(t *testing.T) {
	s := healthy(t)
	s.Operator.Image = "docker.io/rook/ceph:v1.20.10"
	s.Cluster.SpecKeyGeneration = 2
	s.Cluster.Cephx = map[string]snapshot.Cephx{
		"mon": {KeyGeneration: 2}, "mgr": {KeyGeneration: 2, KeyType: "aes256k"}, "osd": {KeyGeneration: 2, KeyType: "aes256k"},
	}
	fs := Preflight(s, Target{RookVersion: "v1.20.10"}, Gates{}, Options{})
	if !reasons(fs, Reject)["NothingToDo"] {
		t.Fatalf("expected NothingToDo: %+v", fs)
	}
	// An explicit rotation on an already-rotated cluster rotates again.
	if !Allowed(Preflight(s, Target{RookVersion: "v1.20.10", RotateDaemonKeys: true}, Gates{}, Options{})) {
		t.Fatal("a second rotation should be allowed")
	}
}

func TestBreaker(t *testing.T) {
	g := Gates{MaxOSDsDown: Int(10), SustainedFor: 10 * time.Minute}
	s := healthy(t)
	s.Ceph = status(t, "mid-restart.json") // 20 down, 0.47% not active
	var b Breaker
	s.Time = time.Unix(1000, 0)
	if trip, _ := b.Observe(s, g); trip {
		t.Fatal("tripped on first bad sample")
	}
	s.Time = time.Unix(1000+9*60, 0)
	if trip, _ := b.Observe(s, g); trip {
		t.Fatal("tripped before sustainedFor")
	}
	s.Time = time.Unix(1000+10*60, 0)
	if trip, reason := b.Observe(s, g); !trip {
		t.Fatalf("did not trip after sustainedFor: %s", reason)
	}

	// A good sample resets it.
	var b2 Breaker
	s.Time = time.Unix(0, 0)
	b2.Observe(s, g)
	good := healthy(t)
	good.Time = time.Unix(300, 0)
	b2.Observe(good, g)
	s.Time = time.Unix(700, 0)
	if trip, _ := b2.Observe(s, g); trip {
		t.Fatal("did not reset after a good sample")
	}
}

func TestZeroIsALimit(t *testing.T) {
	s := healthy(t)
	s.Ceph = status(t, "mid-restart.json")
	if p := Problems(s, Gates{MaxOSDsDown: Int(0), MaxPGsNotActivePercent: Float(0)}); len(p) != 2 {
		t.Fatalf("explicit zero limits not applied: %v", p)
	}
}

func TestBreakerOnLongDegradedCephFS(t *testing.T) {
	g := Gates{FSDegradedFor: 10 * time.Minute}
	s := healthy(t)
	s.Ceph.Health.Checks["FS_DEGRADED"] = ceph.Check{Severity: "HEALTH_WARN"}
	var b Breaker
	s.Time = time.Unix(0, 0)
	if trip, _ := b.Observe(s, g); trip {
		t.Fatal("tripped at once on an MDS failover")
	}
	s.Time = time.Unix(9*60, 0)
	if trip, _ := b.Observe(s, g); trip {
		t.Fatal("tripped before fsDegradedFor")
	}
	s.Time = time.Unix(10*60, 0)
	if trip, reason := b.Observe(s, g); !trip || !strings.Contains(reason, "MDS") {
		t.Fatalf("did not trip on a CephFS degraded for 10m: %q", reason)
	}
}

func TestBreakerDefaultsTolerateABatch(t *testing.T) {
	s := healthy(t)
	s.Ceph = status(t, "mid-restart.json")
	if p := Problems(s, Gates{}); len(p) != 0 {
		t.Fatalf("a normal batch tripped the defaults: %v", p)
	}
}

// daemons is a small cluster's daemon Deployments, all on one version.
func daemons(rook, ceph string) []snapshot.Daemon {
	var out []snapshot.Daemon
	for _, n := range []string{"mon-a", "mgr-a", "osd-0", "osd-1"} {
		out = append(out, snapshot.Daemon{Name: "rook-ceph-" + n, RookVersion: rook, CephVersion: ceph})
	}
	return out
}

// Rook writes the CephCluster's version before it restarts anything, and
// skips the OSDs of a cordoned node without an error, so a run that does not
// rotate keys must look at the daemons themselves.
func TestDoneNeedsEveryDaemonOnTheTarget(t *testing.T) {
	cephOnly := Target{CephImage: "quay.io/ceph/ceph:v19.2.7"}
	rookOnly := Target{RookVersion: "v1.20.10"}
	cases := map[string]struct {
		target  Target
		daemons func() []snapshot.Daemon
		want    string // "" means done
	}{
		"ceph: all moved": {cephOnly, func() []snapshot.Daemon { return daemons("v1.20.0", "19.2.7-0") }, ""},
		"rook: all moved": {rookOnly, func() []snapshot.Daemon { return daemons("v1.20.10", "19.2.3-0") }, ""},
		"ceph: skipped OSD": {cephOnly, func() []snapshot.Daemon {
			d := daemons("v1.20.0", "19.2.7-0")
			d[3].CephVersion = "19.2.3-0"
			return d
		}, "1 of 4 daemons not on Ceph 19.2.7: rook-ceph-osd-1"},
		"rook: nothing moved yet": {rookOnly, func() []snapshot.Daemon { return daemons("v1.20.0", "19.2.7-0") },
			"4 of 4 daemons not on Rook 1.20.10: rook-ceph-mon-a, rook-ceph-mgr-a, rook-ceph-osd-0 and 1 more"},
		"no version label": {cephOnly, func() []snapshot.Daemon {
			d := daemons("v1.20.0", "19.2.7-0")
			d[0].CephVersion = ""
			return d
		}, "1 of 4 daemons not on Ceph 19.2.7: rook-ceph-mon-a"},
		"old pods still serving": {cephOnly, func() []snapshot.Daemon {
			d := daemons("v1.20.0", "19.2.7-0")
			d[1].OldPods = true
			return d
		}, "1 of 4 daemons may still run old pods: rook-ceph-mgr-a"},
		// Old pods hold the old keys, whatever the versions.
		"rotation only, old pods still serving": {Target{RotateDaemonKeys: true}, func() []snapshot.Daemon {
			d := daemons("v1.20.10", "19.2.7-0")
			d[1].OldPods = true
			return d
		}, "1 of 4 daemons may still run old pods: rook-ceph-mgr-a"},
		"none found": {cephOnly, func() []snapshot.Daemon { return nil }, "no Ceph daemon Deployments found"},
	}
	for name, tc := range cases {
		s := healthy(t)
		s.Ceph = status(t, "muted.json") // HEALTH_OK, clean
		s.Operator.Image = "docker.io/rook/ceph:v1.20.10"
		s.Daemons = tc.daemons()
		if got := strings.Join(Done(s, tc.target), "; "); got != tc.want {
			t.Errorf("%s: pending %q, want %q", name, got, tc.want)
		}
	}
}

func TestDone(t *testing.T) {
	tg := Target{CephImage: "quay.io/ceph/ceph:v19.2.7", RookVersion: "v1.20.10", RotateDaemonKeys: true, KeyGeneration: 2}
	s := healthy(t)
	if len(Done(s, tg)) == 0 {
		t.Fatal("not done yet should report pending")
	}

	s.Ceph = status(t, "muted.json") // HEALTH_OK, clean
	s.Operator.Image = "docker.io/rook/ceph:v1.20.10"
	s.Cluster.Cephx = map[string]snapshot.Cephx{
		"mon": {KeyGeneration: 2}, "admin": {KeyGeneration: 2},
		"mgr": {KeyGeneration: 2, KeyType: "aes256k"}, "osd": {KeyGeneration: 2, KeyType: "aes256k"},
	}
	s.Children = []snapshot.Child{{Kind: "CephFilesystem", Name: "fs", Phase: "Ready", Daemon: snapshot.Cephx{KeyGeneration: 2}}}
	s.Daemons = daemons("v1.20.10", "19.2.7-0")
	if p := Done(s, tg); len(p) != 0 {
		t.Fatalf("expected done, pending %v", p)
	}

	// Rook issue 18240: OSD keys stayed at generation 1 while the rest rotated.
	s.Cluster.Cephx["osd"] = snapshot.Cephx{KeyGeneration: 1, KeyType: "aes"}
	if p := Done(s, tg); len(p) != 2 {
		t.Fatalf("OSD keys left behind not reported: %v", p)
	}
}

func TestCSIPluginServiceAccounts(t *testing.T) {
	plugins := []string{"rbd-ctrlplugin-sa", "rbd-nodeplugin-sa", "cephfs-ctrlplugin-sa", "cephfs-nodeplugin-sa"}
	from119 := func() snapshot.Snapshot {
		s := healthy(t)
		s.Operator.Image = "docker.io/rook/ceph:v1.19.5"
		s.CSI = snapshot.CSI{Drivers: []string{"cephfs", "rbd"}}
		return s
	}
	cases := []struct {
		name   string
		mutate func(*snapshot.Snapshot, *Gates)
		reject bool
	}{
		{"missing on a 1.19 start", func(s *snapshot.Snapshot, g *Gates) {}, true},
		{"present", func(s *snapshot.Snapshot, g *Gates) { s.CSI.ServiceAccounts = plugins }, false},
		{"one missing", func(s *snapshot.Snapshot, g *Gates) { s.CSI.ServiceAccounts = plugins[:3] }, true},
		{"only rbd in use", func(s *snapshot.Snapshot, g *Gates) {
			s.CSI.Drivers, s.CSI.ServiceAccounts = []string{"rbd"}, plugins[:2]
		}, false},
		{"prefix, unprefixed accounts", func(s *snapshot.Snapshot, g *Gates) {
			g.CSIServiceAccountPrefix = "ceph-csi-"
			s.CSI.ServiceAccounts = plugins
		}, true},
		{"prefix, prefixed accounts", func(s *snapshot.Snapshot, g *Gates) {
			g.CSIServiceAccountPrefix = "ceph-csi-"
			for _, n := range plugins {
				s.CSI.ServiceAccounts = append(s.CSI.ServiceAccounts, "ceph-csi-"+n)
			}
		}, false},
		{"names a Driver sets", func(s *snapshot.Snapshot, g *Gates) {
			s.CSI.Drivers = []string{"rbd"}
			s.CSI.DriverServiceAccounts = map[string]string{"rbd-ctrlplugin": "my-ctrl", "rbd-nodeplugin": "my-node"}
			s.CSI.ServiceAccounts = []string{"my-ctrl", "my-node"}
		}, false},
		{"a Driver names one, the other defaults", func(s *snapshot.Snapshot, g *Gates) {
			s.CSI.Drivers = []string{"rbd"}
			s.CSI.DriverServiceAccounts = map[string]string{"rbd-ctrlplugin": "my-ctrl"}
			s.CSI.ServiceAccounts = []string{"my-ctrl"}
		}, true},
		{"no driver in use", func(s *snapshot.Snapshot, g *Gates) { s.CSI.Drivers = nil }, false},
	}
	for _, c := range cases {
		s, g := from119(), Gates{}
		c.mutate(&s, &g)
		fs := Preflight(s, rotate, g, Options{})
		if got := reasons(fs, Reject)["CSIServiceAccountsMissing"]; got != c.reject {
			t.Errorf("%s: rejected=%v, want %v; findings %+v", c.name, got, c.reject, fs)
		}
	}
	// Below 1.20 Rook runs its own CSI pods, which need none of these.
	s := from119()
	if reasons(Preflight(s, Target{}, Gates{}, Options{}), Reject)["CSIServiceAccountsMissing"] {
		t.Error("rejected a target that stays on Rook 1.19")
	}
}

// Settings that let Rook upgrade past its own health checks defeat the gates.
func TestUnsafeUpgradeChecksRejected(t *testing.T) {
	for name, mutate := range map[string]func(*snapshot.Snapshot){
		"skipUpgradeChecks": func(s *snapshot.Snapshot) { s.Cluster.SkipUpgradeChecks = true },
		"continueUpgradeAfterChecksEvenIfNotHealthy": func(s *snapshot.Snapshot) {
			s.Cluster.ContinueUpgradeAfterChecksEvenIfNotHealthy = true
		},
	} {
		s := healthy(t)
		mutate(&s)
		if !reasons(Preflight(s, rotate, Gates{}, Options{}), Reject)["UnsafeUpgradeChecks"] {
			t.Errorf("%s: not rejected", name)
		}
	}
	if reasons(Preflight(healthy(t), rotate, Gates{}, Options{}), Reject)["UnsafeUpgradeChecks"] {
		t.Error("rejected a cluster with neither set")
	}
}

// No driver found is visible, not a silent skip.
func TestCSIGateNoDriverIsReported(t *testing.T) {
	s := healthy(t)
	s.Operator.Image = "docker.io/rook/ceph:v1.19.5"
	s.CSI = snapshot.CSI{}
	var found bool
	for _, f := range Preflight(s, rotate, Gates{}, Options{}) {
		if f.Gate == "CSIServiceAccounts" && f.Verdict == Pass && strings.Contains(f.Message, "skipped") {
			found = true
		}
	}
	if !found {
		t.Error("want a CSIServiceAccounts pass finding that says the check was skipped")
	}
}
