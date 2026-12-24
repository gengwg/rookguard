package engine

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"

	"github.com/gengwg/rookguard/internal/ceph"
	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/snapshot"
)

// fakeCluster models the operator Deployment and the CephCluster.
type fakeCluster struct {
	s        snapshot.Snapshot
	calls    []string
	pauseErr error
	patchErr error
	waitErr  error
	lockErr  error
	// toolboxErr fails a change of the toolbox image.
	toolboxErr error
	// snapshotErrs fails that many reads after the first of a step.
	snapshotErrs int
	reads        int
	// waitHook runs at the start of WaitOperator, e.g. to cancel the step's context.
	waitHook func()
}

func (f *fakeCluster) Snapshot(context.Context) (snapshot.Snapshot, error) {
	f.reads++
	if f.reads > 1 && f.snapshotErrs > 0 {
		f.snapshotErrs--
		return snapshot.Snapshot{}, errors.New("read failed")
	}
	return f.s, nil
}
func (f *fakeCluster) Pause(context.Context) error {
	f.calls = append(f.calls, "pause")
	if f.pauseErr != nil {
		return f.pauseErr
	}
	if f.s.Operator.PausedReplicas == 0 {
		f.s.Operator.PausedReplicas = 1
	}
	f.s.Operator.Replicas, f.s.Operator.ReadyReplicas = 0, 0
	return nil
}
func (f *fakeCluster) Resume(context.Context) error {
	f.calls = append(f.calls, "resume")
	if f.s.Operator.PausedReplicas > 0 {
		f.s.Operator.Replicas, f.s.Operator.ReadyReplicas, f.s.Operator.PausedReplicas = 1, 1, 0
	}
	return nil
}
func (f *fakeCluster) PatchCephCluster(_ context.Context, spec map[string]any) error {
	f.calls = append(f.calls, "patch")
	return f.patchErr
}
func (f *fakeCluster) SetToolboxImage(_ context.Context, image string) error {
	f.calls = append(f.calls, "toolbox "+image)
	if f.toolboxErr != nil {
		return f.toolboxErr
	}
	f.s.ToolboxImage = image
	return nil
}
func (f *fakeCluster) Lock(_ context.Context, runID string) error {
	f.calls = append(f.calls, "lock "+runID)
	if f.lockErr != nil {
		return f.lockErr
	}
	f.s.Cluster.RunLock, f.s.Operator.RunLock = runID, runID
	return nil
}
func (f *fakeCluster) Unlock(_ context.Context, runID string, _ bool) error {
	f.calls = append(f.calls, "unlock "+runID)
	f.s.Cluster.RunLock, f.s.Operator.RunLock = "", ""
	return nil
}
func (f *fakeCluster) RestartToolbox(context.Context) error {
	f.calls = append(f.calls, "restart-toolbox")
	return nil
}
func (f *fakeCluster) WaitOperator(ctx context.Context, _ int32, _ string, _ time.Duration) error {
	if f.waitHook != nil {
		f.waitHook()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return f.waitErr
}
func (f *fakeCluster) Ceph(_ context.Context, args ...string) ([]byte, error) {
	f.calls = append(f.calls, "ceph "+strings.Join(args, " "))
	if len(args) >= 3 && args[0] == "health" && args[1] == "mute" && f.s.Ceph != nil {
		c := f.s.Ceph.Health.Checks[args[2]]
		c.Muted = true
		f.s.Ceph.Health.Checks[args[2]] = c
		f.s.Ceph.Health.Mutes = append(f.s.Ceph.Health.Mutes, struct {
			Code   string `json:"code"`
			Sticky bool   `json:"sticky"`
		}{args[2], true})
	}
	if len(args) >= 3 && args[0] == "health" && args[1] == "unmute" {
		if f.s.Ceph == nil || !f.s.Ceph.Muted(args[2]) {
			return nil, errors.New("not muted")
		}
		var keep = f.s.Ceph.Health.Mutes[:0]
		for _, m := range f.s.Ceph.Health.Mutes {
			if m.Code != args[2] {
				keep = append(keep, m)
			}
		}
		f.s.Ceph.Health.Mutes = keep
	}
	return nil, nil
}
func (f *fakeCluster) Clientset() kubernetes.Interface { return nil }

// fakeCharts models two Helm releases. upgradeErr fails an upgrade of the
// named release after it has written a revision and, for the operator,
// applied the new image, as a server-side apply conflict can.
type fakeCharts struct {
	c           *fakeCluster
	revisions   map[string]int
	upgradeErr  map[string]error
	rollbackErr map[string]error
	// renderOld makes the operator chart upgrade leave the old image, as a
	// release whose values pin image.tag would.
	renderOld bool
	// startsOnError makes a failing operator upgrade still apply its
	// Deployment, as a partly applied server-side apply does.
	startsOnError bool
	// changesOnError makes a failing cluster upgrade still change the
	// CephCluster, as Helm does when a later object is the one that fails.
	changesOnError bool
	calls          []string
}

func (h *fakeCharts) Current(r helmx.Release) (helmx.Info, error) {
	return helmx.Info{Revision: 1, ChartVersion: "v1.20.0", Values: map[string]any{}}, nil
}
func (h *fakeCharts) Latest(r helmx.Release) (int, error) { return h.revisions[r.Name], nil }
func (h *fakeCharts) Upgrade(_ context.Context, r helmx.Release, v string, set map[string]any) (int, error) {
	h.calls = append(h.calls, "upgrade "+r.Name)
	h.revisions[r.Name]++
	if r.Name == "rook-ceph" && !h.renderOld {
		h.c.s.Operator.Image = "docker.io/rook/ceph:" + v
	}
	err := h.upgradeErr[r.Name]
	if err != nil && r.Name == "rook-ceph" && h.startsOnError {
		h.c.s.Operator.Replicas, h.c.s.Operator.ReadyReplicas = 1, 1
	}
	if err != nil && !h.changesOnError {
		return 0, err
	}
	if r.Name == "rook-ceph-cluster" {
		spec := set["cephClusterSpec"].(map[string]any)
		if cv, ok := spec["cephVersion"].(map[string]any); ok {
			h.c.s.Cluster.Image = cv["image"].(string)
		}
		if sec, ok := spec["security"].(map[string]any); ok {
			d := sec["cephx"].(map[string]any)["daemon"].(map[string]any)
			h.c.s.Cluster.SpecRotationPolicy = d["keyRotationPolicy"].(string)
			h.c.s.Cluster.SpecKeyGeneration = d["keyGeneration"].(int)
		}
	}
	return h.revisions[r.Name], err
}

// Rollback models Helm: restoring the baseline manifest also restores its
// replica count, so the old operator starts at once.
func (h *fakeCharts) Rollback(r helmx.Release, rev int) error {
	h.calls = append(h.calls, "rollback "+r.Name)
	if err := h.rollbackErr[r.Name]; err != nil {
		return err
	}
	h.revisions[r.Name]++
	if r.Name == "rook-ceph" {
		h.c.s.Operator.Image = "docker.io/rook/ceph:v1.20.0"
		h.c.s.Operator.Replicas, h.c.s.Operator.ReadyReplicas = 1, 1
	}
	return nil
}

func healthyStatus(t *testing.T) *ceph.Status {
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

func daemons(rook, ceph string) []snapshot.Daemon {
	return []snapshot.Daemon{
		{Name: "rook-ceph-mon-a", RookVersion: rook, CephVersion: ceph},
		{Name: "rook-ceph-osd-0", RookVersion: rook, CephVersion: ceph},
		{Name: "rook-ceph-osd-1", RookVersion: rook, CephVersion: ceph},
	}
}

func setup(t *testing.T) (*Engine, *fakeCluster, *fakeCharts) {
	c := &fakeCluster{s: snapshot.Snapshot{
		Ceph: healthyStatus(t),
		Cluster: snapshot.Cluster{
			Namespace: "rook-ceph", Name: "rook-ceph", Phase: "Ready",
			Image: "quay.io/ceph/ceph:v19.2.3", RunningVersion: "19.2.3-0",
			Cephx: map[string]snapshot.Cephx{"mon": {KeyGeneration: 1}, "mgr": {KeyGeneration: 1}, "osd": {KeyGeneration: 1}},
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"},
		},
		Operator: snapshot.Operator{
			Image: "docker.io/rook/ceph:v1.20.0", Replicas: 1, ReadyReplicas: 1,
			Owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph", Namespace: "rook-ceph"},
		},
		Daemons: daemons("v1.20.0", "19.2.3-0"),
	}}
	h := &fakeCharts{c: c, revisions: map[string]int{"rook-ceph": 1, "rook-ceph-cluster": 1}, upgradeErr: map[string]error{}, rollbackErr: map[string]error{}}
	return &Engine{K: c, H: h}, c, h
}

var fleetTarget = gate.Target{RookVersion: "v1.20.10", CephImage: "quay.io/ceph/ceph:v19.2.7", RotateDaemonKeys: true}

func run(t *testing.T, e *Engine, st *State, steps int) {
	if st.RunID == "" {
		st.RunID = "run-1"
	}
	for i := 0; i < steps && !st.Terminal(); i++ {
		if err := e.Step(context.Background(), fleetTarget, st, Control{}); err != nil {
			t.Fatalf("step %s: %v", st.Step, err)
		}
	}
}

func TestStartsWithPlan(t *testing.T) {
	e, _, _ := setup(t)
	var st State
	run(t, e, &st, 1)
	if st.Phase != PhaseRunning || st.Step != StepHoldOperator || st.Plan.Target.KeyGeneration != 2 {
		t.Fatalf("state = %+v", st)
	}
	if st.BaselineOperatorImage != "docker.io/rook/ceph:v1.20.0" || st.OperatorRevision != 1 || st.ClusterRevision != 1 {
		t.Fatalf("baseline = %q op=%d cl=%d", st.BaselineOperatorImage, st.OperatorRevision, st.ClusterRevision)
	}
}

func TestHappyPathReachesWatch(t *testing.T) {
	e, c, h := setup(t)
	var st State
	run(t, e, &st, 4)
	if st.Step != StepWatch || st.Phase != PhaseRunning {
		t.Fatalf("state = %s %s %s", st.Phase, st.Step, st.Message)
	}
	if strings.Join(h.calls, ",") != "upgrade rook-ceph,upgrade rook-ceph-cluster,upgrade rook-ceph" {
		t.Fatalf("helm calls = %v", h.calls)
	}
	if c.calls[0] != "lock run-1" || c.calls[1] != "pause" {
		t.Fatalf("lock and hold must come before the chart upgrade: %v", c.calls)
	}
}

// The e2e failure: the operator chart upgrade failed on conflicts, but left a
// failed revision and the new operator image. The rollback must still run
// (the deployed revision did not change) and must not start the new operator.
func TestFailedHoldRollsBackAndKeepsOperatorOnBaseline(t *testing.T) {
	e, c, h := setup(t)
	h.upgradeErr["rook-ceph"] = errors.New("conflict occurred while applying object")
	var st State
	run(t, e, &st, 3)
	if st.Phase != PhaseFailed || st.Reason != "HoldFailed" {
		t.Fatalf("state = %s %s %s", st.Phase, st.Reason, st.Message)
	}
	if !contains(h.calls, "rollback rook-ceph") {
		t.Fatalf("operator release not rolled back: %v", h.calls)
	}
	if c.s.Operator.Image != "docker.io/rook/ceph:v1.20.0" || c.s.Operator.Replicas != 1 {
		t.Fatalf("operator = %s x%d", c.s.Operator.Image, c.s.Operator.Replicas)
	}
}

func TestFailedRollbackHoldsOperatorAtZero(t *testing.T) {
	e, c, h := setup(t)
	h.upgradeErr["rook-ceph"] = errors.New("conflict")
	h.rollbackErr["rook-ceph"] = errors.New("rollback conflict")
	var st State
	run(t, e, &st, 3)
	if st.Phase != PhaseFailed || st.Reason != "HoldFailedRollbackIncomplete" {
		t.Fatalf("state = %s %s %s", st.Phase, st.Reason, st.Message)
	}
	if c.s.Operator.Replicas != 0 {
		t.Fatalf("new operator image %s left running with %d replicas", c.s.Operator.Image, c.s.Operator.Replicas)
	}
	if contains(c.calls, "resume") {
		t.Fatalf("resumed an operator that is not on the baseline image: %v", c.calls)
	}
}

func TestFailedApplyRollsBackClusterBeforeOperator(t *testing.T) {
	e, c, h := setup(t)
	h.upgradeErr["rook-ceph-cluster"] = errors.New("chart not found")
	var st State
	run(t, e, &st, 4)
	if st.Phase != PhaseFailed || st.Reason != "ApplyFailed" {
		t.Fatalf("state = %s %s %s", st.Phase, st.Reason, st.Message)
	}
	i, j := index(h.calls, "rollback rook-ceph-cluster"), index(h.calls, "rollback rook-ceph")
	if i < 0 || j < 0 || i > j {
		t.Fatalf("rollback order = %v (cluster must go first)", h.calls)
	}
	if c.s.Operator.Image != "docker.io/rook/ceph:v1.20.0" || c.s.Operator.Replicas != 1 {
		t.Fatalf("operator = %s x%d", c.s.Operator.Image, c.s.Operator.Replicas)
	}
}

func TestRejectAndWait(t *testing.T) {
	e, c, _ := setup(t)
	c.s.EncryptedOSDs = 2
	var st State
	run(t, e, &st, 1)
	if st.Phase != PhaseRejected || st.Reason != "EncryptedOSDs" {
		t.Fatalf("state = %s %s", st.Phase, st.Reason)
	}

	e, c, h := setup(t)
	c.s.StorageNodes = []snapshot.Node{{Name: "n1", Unschedulable: true}}
	st = State{}
	run(t, e, &st, 3)
	if st.Phase != PhasePending || st.Reason != "StorageNodeCordoned" || st.Plan != nil || len(h.calls) != 0 {
		t.Fatalf("state = %s %s, helm calls %v", st.Phase, st.Reason, h.calls)
	}
}

func watching(t *testing.T) (*Engine, *fakeCluster, *State) {
	e, c, _ := setup(t)
	st := State{RunID: "run-1"}
	run(t, e, &st, 4)
	if st.Step != StepWatch {
		t.Fatalf("not watching: %s", st.Step)
	}
	return e, c, &st
}

func TestBreakerPausesUntilCleared(t *testing.T) {
	e, c, st := watching(t)
	e.Cfg.Gates = gate.Gates{MaxOSDsDown: gate.Int(1), SustainedFor: time.Minute}
	bad := *c.s.Ceph
	bad.OSDMap.NumUpOSDs = bad.OSDMap.NumOSDs - 5
	c.s.Ceph = &bad
	base := time.Unix(1000, 0)
	for _, dt := range []time.Duration{0, 30 * time.Second, 61 * time.Second} {
		c.s.Time = base.Add(dt)
		if err := e.Step(context.Background(), fleetTarget, st, Control{}); err != nil {
			t.Fatal(err)
		}
	}
	if st.Phase != PhasePaused || st.PausedBy != "breaker" || c.s.Operator.Replicas != 0 {
		t.Fatalf("breaker did not pause: %s %s replicas=%d", st.Phase, st.PausedBy, c.s.Operator.Replicas)
	}
	// Still paused without a person clearing it, even after the cluster recovers.
	c.s.Ceph = healthyStatus(t)
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy != "breaker" || c.s.Operator.Replicas != 0 {
		t.Fatal("breaker pause released itself")
	}
	// Someone scales the operator up while the breaker holds it: held again.
	c.s.Operator.Replicas, c.s.Operator.ReadyReplicas, c.s.Operator.PausedReplicas = 1, 1, 0
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if c.s.Operator.Replicas != 0 {
		t.Fatal("breaker pause not re-asserted after the operator was scaled up")
	}
	// Cleared while the requester also asks for a pause: stays paused, now by the user.
	_ = e.Step(context.Background(), fleetTarget, st, Control{ClearBreaker: true, Pause: true})
	if st.PausedBy != "user" || c.s.Operator.Replicas != 0 {
		t.Fatalf("after clear+pause: %s replicas=%d", st.PausedBy, c.s.Operator.Replicas)
	}
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy != "" || st.Phase != PhaseRunning || c.s.Operator.Replicas != 1 {
		t.Fatalf("did not resume: %s %s replicas=%d", st.Phase, st.PausedBy, c.s.Operator.Replicas)
	}
}

func TestToolboxRestartAfterAuthFailures(t *testing.T) {
	e, c, st := watching(t)
	c.s.Ceph, c.s.CephErr = nil, "handle_auth_bad_method ... [errno 13] RADOS permission denied"
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if contains(c.calls, "restart-toolbox") {
		t.Fatal("restarted after a single failed read")
	}
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if !contains(c.calls, "restart-toolbox") || st.ToolboxRestarts != 1 {
		t.Fatalf("no toolbox restart after two auth failures: %v", c.calls)
	}
}

func TestWatchDoneThenVerify(t *testing.T) {
	e, c, st := watching(t)
	ok, err := os.ReadFile("../ceph/testdata/muted.json")
	if err != nil {
		t.Fatal(err)
	}
	s, _ := ceph.Parse(ok)
	c.s.Ceph = &s
	c.s.Cluster.RunningVersion = "19.2.7-0"
	c.s.Cluster.Cephx = map[string]snapshot.Cephx{
		"mon": {KeyGeneration: 2}, "admin": {KeyGeneration: 2},
		"mgr": {KeyGeneration: 2, KeyType: "aes256k"}, "osd": {KeyGeneration: 2, KeyType: "aes256k"},
	}
	c.s.Daemons = daemons("v1.20.10", "19.2.7-0")
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.Step != StepVerify {
		t.Fatalf("not verifying: %s pending %v", st.Step, st.Pending)
	}
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.Phase != PhaseSucceeded {
		t.Fatalf("not succeeded: %s %s", st.Phase, st.Message)
	}
}

// Without a key rotation only the daemons show whether Rook finished: it
// reports the new version and Ready although it skipped a cordoned node's OSD.
func TestRunWithoutRotationWaitsForASkippedOSD(t *testing.T) {
	e, c, _ := setup(t)
	ok, err := os.ReadFile("../ceph/testdata/muted.json") // HEALTH_OK, clean
	if err != nil {
		t.Fatal(err)
	}
	clean, _ := ceph.Parse(ok)
	c.s.Ceph = &clean
	tg := gate.Target{CephImage: "quay.io/ceph/ceph:v19.2.5"}
	st := State{RunID: "run-1"}
	step := func() {
		t.Helper()
		if err := e.Step(context.Background(), tg, &st, Control{}); err != nil {
			t.Fatal(err)
		}
	}
	step() // start
	step() // the CephCluster changes under the running operator
	c.s.Cluster.RunningVersion = "19.2.5-0"
	c.s.Daemons = daemons("v1.20.0", "19.2.5-0")
	c.s.Daemons[2].CephVersion = "19.2.3-0"
	step()
	if st.Step != StepWatch || !strings.Contains(st.Message, "rook-ceph-osd-1") {
		t.Fatalf("with an OSD left on the old Ceph: %s %s: %s", st.Phase, st.Step, st.Message)
	}

	c.s.Daemons[2].CephVersion = "19.2.5-0" // the node is back and Rook moved it
	step()
	step()
	if st.Phase != PhaseSucceeded {
		t.Fatalf("not finished: %s %s: %s", st.Phase, st.Step, st.Message)
	}
}

// Rook v1.20.10 stops at HEALTH_ERR after an operator restart once the mons
// run 19.2.7 (seen in e2e after a pause and resume). rookguard mutes the two
// expected checks, and the done check still counts them until they clear.
func TestUnsticksRookAndUnmutesAtTheEnd(t *testing.T) {
	e, c, st := watching(t)
	c.s.Cluster.Message = "failed the ceph version check: ceph status in namespace rook-ceph is not healthy, refusing to upgrade."
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if len(st.Muted) != 2 || !contains(c.calls, "ceph health mute AUTH_INSECURE_SERVICE_KEY_TYPE 2h --sticky") {
		t.Fatalf("did not mute: %v %v", st.Muted, c.calls)
	}
	// Muted ERR checks still hold the run in Watch.
	c.s.Cluster.Message = ""
	c.s.Cluster.Phase = "Ready"
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.Step != StepWatch {
		t.Fatalf("a mute let the run finish: %s", st.Step)
	}

	// The checks clear; verify unmutes once, and a repeated verify (after a
	// crash before the state was saved) does not fail on the unmuted checks.
	ok, _ := os.ReadFile("../ceph/testdata/muted.json")
	clean, _ := ceph.Parse(ok)
	clean.Health.Mutes = c.s.Ceph.Health.Mutes
	c.s.Ceph = &clean
	c.s.Cluster.RunningVersion = "19.2.7-0"
	c.s.Cluster.Cephx = map[string]snapshot.Cephx{
		"mon": {KeyGeneration: 2}, "admin": {KeyGeneration: 2},
		"mgr": {KeyGeneration: 2, KeyType: "aes256k"}, "osd": {KeyGeneration: 2, KeyType: "aes256k"},
	}
	c.s.Daemons = daemons("v1.20.10", "19.2.7-0")
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	saved := *st
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.Phase != PhaseSucceeded || len(c.s.Ceph.Health.Mutes) != 0 {
		t.Fatalf("after verify: %s %s mutes=%v", st.Phase, st.Message, c.s.Ceph.Health.Mutes)
	}
	again := saved
	if err := e.Step(context.Background(), fleetTarget, &again, Control{}); err != nil || again.Phase != PhaseSucceeded {
		t.Fatalf("repeated verify: %v %s %s", err, again.Phase, again.Message)
	}

	// A HEALTH_ERR outside the allow list is not muted.
	e2, c2, st2 := watching(t)
	c2.s.Cluster.Message = "refusing to upgrade"
	c2.s.Ceph.Health.Checks["OSD_FULL"] = ceph.Check{Severity: "HEALTH_ERR"}
	_ = e2.Step(context.Background(), fleetTarget, st2, Control{})
	if len(st2.Muted) != 0 {
		t.Fatalf("muted with an unexpected ERR present: %v", st2.Muted)
	}
}

func TestClusterRollbackFailureKeepsOperatorHeld(t *testing.T) {
	e, c, h := setup(t)
	h.upgradeErr["rook-ceph-cluster"] = errors.New("apply failed")
	h.rollbackErr["rook-ceph-cluster"] = errors.New("rollback failed")
	var st State
	run(t, e, &st, 4)
	if st.Phase != PhaseFailed || st.Reason != "ApplyFailedRollbackIncomplete" {
		t.Fatalf("state = %s %s %s", st.Phase, st.Reason, st.Message)
	}
	if contains(h.calls, "rollback rook-ceph") {
		t.Fatalf("operator rolled back (and so restarted) over an un-undone cluster change: %v", h.calls)
	}
	if c.s.Operator.Replicas != 0 || !st.Locked {
		t.Fatalf("operator replicas %d, locked %v: must stay held and locked", c.s.Operator.Replicas, st.Locked)
	}
}

func TestCancelledContextStopsWithoutRollback(t *testing.T) {
	e, c, h := setup(t)
	st := State{RunID: "run-1"}
	run(t, e, &st, 1) // start
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := e.Step(ctx, fleetTarget, &st, Control{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if st.Terminal() || st.Step != StepHoldOperator || contains(h.calls, "rollback rook-ceph") {
		t.Fatalf("a cancelled step changed the run: %s %s, helm %v", st.Phase, st.Step, h.calls)
	}
	_ = c
}

func TestHoldWithWrongImageRollsBack(t *testing.T) {
	e, c, h := setup(t)
	c.waitErr = errors.New("not at 0 on v1.20.10")
	h.renderOld = true
	var st State
	run(t, e, &st, 2)
	if st.Phase != PhaseFailed || st.Reason != "HoldFailed" || !strings.Contains(st.Message, "want v1.20.10") {
		t.Fatalf("state = %s %s %s", st.Phase, st.Reason, st.Message)
	}
	if st.Step != StepHoldOperator || contains(h.calls, "upgrade rook-ceph-cluster") {
		t.Fatalf("went on to change the cluster: %v", h.calls)
	}
}

func TestStartErrorWithRunningOperatorGoesToWatch(t *testing.T) {
	e, c, h := setup(t)
	var st State
	run(t, e, &st, 3) // start, hold, apply
	h.upgradeErr["rook-ceph"] = errors.New("timed out waiting for the condition")
	h.startsOnError = true
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	_ = c
	if st.Step != StepWatch || st.Terminal() {
		t.Fatalf("state = %s %s %s", st.Phase, st.Step, st.Message)
	}
}

func TestTimeouts(t *testing.T) {
	// Before the new operator runs: roll back.
	e, c, _ := setup(t)
	now := time.Unix(10000, 0)
	e.Now = func() time.Time { return now }
	e.Cfg.MaxDuration = time.Hour
	var st State
	run(t, e, &st, 2) // start, hold
	now = now.Add(2 * time.Hour)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if st.Phase != PhaseFailed || st.Reason != "Timeout" || c.s.Operator.Image != "docker.io/rook/ceph:v1.20.0" {
		t.Fatalf("state = %s %s %s, operator %s", st.Phase, st.Reason, st.Message, c.s.Operator.Image)
	}

	// While watching: hold, clearable.
	e2, c2, st2 := watching(t)
	t0 := time.Unix(20000, 0)
	e2.Now = func() time.Time { return t0 }
	start := t0
	st2.ClockFrom = &start
	e2.Cfg.MaxDuration = time.Hour
	t0 = t0.Add(2 * time.Hour)
	_ = e2.Step(context.Background(), fleetTarget, st2, Control{})
	if st2.Terminal() || st2.PausedBy != "breaker" || c2.s.Operator.Replicas != 0 {
		t.Fatalf("watch timeout: %s %s replicas=%d", st2.Phase, st2.PausedBy, c2.s.Operator.Replicas)
	}
	_ = e2.Step(context.Background(), fleetTarget, st2, Control{ClearBreaker: true})
	if st2.PausedBy != "" || c2.s.Operator.Replicas != 1 {
		t.Fatalf("clear after timeout did not resume: %s replicas=%d", st2.PausedBy, c2.s.Operator.Replicas)
	}
}

func TestLongUserPauseBecomesAdminHold(t *testing.T) {
	e, c, st := watching(t)
	t0 := time.Unix(30000, 0)
	e.Now = func() time.Time { return t0 }
	e.Cfg.MaxPause = time.Hour
	_ = e.Step(context.Background(), fleetTarget, st, Control{Pause: true})
	t0 = t0.Add(2 * time.Hour)
	_ = e.Step(context.Background(), fleetTarget, st, Control{Pause: true})
	if st.PausedBy != "breaker" || c.s.Operator.Replicas != 0 {
		t.Fatalf("long pause: %s replicas=%d", st.PausedBy, c.s.Operator.Replicas)
	}
	// The requester lifting the pause no longer releases it.
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy != "breaker" {
		t.Fatal("requester released an admin hold")
	}
}

func TestOperatorPauseAnnotationIsHonoured(t *testing.T) {
	e, c, st := watching(t)
	c.s.Operator.PauseRequested = true
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy != "user" || c.s.Operator.Replicas != 0 {
		t.Fatalf("operator-level pause ignored: %s replicas=%d", st.PausedBy, c.s.Operator.Replicas)
	}
	// Before the start step too: nothing runs.
	e2, c2, h2 := setup(t)
	var st2 State
	run(t, e2, &st2, 3) // start, hold, apply
	c2.s.Operator.PauseRequested = true
	_ = e2.Step(context.Background(), fleetTarget, &st2, Control{})
	if st2.Step != StepStartOperator || st2.Phase != PhasePaused || len(h2.calls) != 2 {
		t.Fatalf("started the operator under a pause: %s %s %v", st2.Phase, st2.Step, h2.calls)
	}
}

func TestLockHeldByAnotherRunWaits(t *testing.T) {
	e, c, h := setup(t)
	c.s.Cluster.RunLock = "run-other"
	var st State
	run(t, e, &st, 1)
	if st.Phase != PhasePending || st.Reason != "RunInProgress" || st.Plan != nil || len(h.calls) != 0 {
		t.Fatalf("state = %s %s, helm %v", st.Phase, st.Reason, h.calls)
	}
}

func TestNoMuteWhenOtherProblems(t *testing.T) {
	e, c, st := watching(t)
	c.s.Cluster.Message = "refusing to upgrade"
	bad := *c.s.Ceph
	bad.OSDMap.NumUpOSDs = bad.OSDMap.NumOSDs - 100
	c.s.Ceph = &bad
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if len(st.Muted) != 0 {
		t.Fatalf("muted while 100 OSDs were down: %v", st.Muted)
	}
}

func TestSucceededReleasesLock(t *testing.T) {
	e, c, st := watching(t)
	ok, _ := os.ReadFile("../ceph/testdata/muted.json")
	s, _ := ceph.Parse(ok)
	c.s.Ceph = &s
	c.s.Cluster.RunningVersion = "19.2.7-0"
	c.s.Cluster.Cephx = map[string]snapshot.Cephx{
		"mon": {KeyGeneration: 2}, "admin": {KeyGeneration: 2},
		"mgr": {KeyGeneration: 2, KeyType: "aes256k"}, "osd": {KeyGeneration: 2, KeyType: "aes256k"},
	}
	c.s.Daemons = daemons("v1.20.10", "19.2.7-0")
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.Phase != PhaseSucceeded || st.Locked || c.s.Cluster.RunLock != "" {
		t.Fatalf("after success: %s locked=%v holder=%q", st.Phase, st.Locked, c.s.Cluster.RunLock)
	}
}

// A lost status write after a rollback replays the step. The lock is gone
// and the old operator runs: the replay must end the run and touch nothing,
// neither re-apply the cluster change nor hold an operator it no longer owns.
func TestReplayedStepAfterRollbackChangesNothing(t *testing.T) {
	e, c, h := setup(t)
	var st State
	run(t, e, &st, 2) // start, hold: now at ApplyCluster
	saved := st
	h.upgradeErr["rook-ceph-cluster"] = errors.New("apply failed")
	_ = e.Step(context.Background(), fleetTarget, &st, Control{}) // ApplyFailed, rolled back, unlocked
	if st.Phase != PhaseFailed || c.s.Cluster.RunLock != "" || c.s.Operator.Replicas != 1 {
		t.Fatalf("setup: %s locked=%q replicas=%d", st.Phase, c.s.Cluster.RunLock, c.s.Operator.Replicas)
	}
	h.upgradeErr["rook-ceph-cluster"] = nil
	calls, kcalls := len(h.calls), len(c.calls)
	replay := saved // the status write of the failure was lost
	_ = e.Step(context.Background(), fleetTarget, &replay, Control{})
	if len(h.calls) != calls || len(c.calls) != kcalls {
		t.Fatalf("replayed step changed the cluster: helm %v, kube %v", h.calls[calls:], c.calls[kcalls:])
	}
	if replay.Phase != PhaseFailed || replay.Reason != "LockLost" || replay.Locked || c.s.Operator.Replicas != 1 {
		t.Fatalf("replay: %s %s locked=%v replicas=%d %s", replay.Phase, replay.Reason, replay.Locked, c.s.Operator.Replicas, replay.Message)
	}
}

// Someone releases the engine's own hold by hand before the cluster change.
func TestHoldReleasedByHandIsNotActedOn(t *testing.T) {
	e, c, h := setup(t)
	var st State
	run(t, e, &st, 2) // start, hold: now at ApplyCluster
	c.s.Operator.Replicas, c.s.Operator.ReadyReplicas, c.s.Operator.PausedReplicas = 1, 1, 0
	calls := len(h.calls)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if len(h.calls) != calls || st.PausedBy != "breaker" || c.s.Operator.Replicas != 0 {
		t.Fatalf("acted on a released hold: %v %s replicas=%d", h.calls[calls:], st.PausedBy, c.s.Operator.Replicas)
	}
}

// Ctrl-C (or a crash) while StartOperator waits for the new operator: the
// resume goes forward to the watch, never back to a hold or a rollback.
func TestInterruptedStartRollsForward(t *testing.T) {
	e, c, h := setup(t)
	t0 := time.Unix(50000, 0)
	e.Now = func() time.Time { return t0 }
	e.Cfg.MaxDuration, e.Cfg.MaxPause = time.Hour, time.Hour
	var st State
	run(t, e, &st, 3) // start, hold, apply: now at StartOperator
	ctx, cancel := context.WithCancel(context.Background())
	c.waitHook = cancel
	if err := e.Step(ctx, fleetTarget, &st, Control{}); !errors.Is(err, context.Canceled) || st.Step != StepStartOperator {
		t.Fatalf("interrupted start: %v at %s", err, st.Step)
	}
	c.waitHook = nil
	calls := len(h.calls)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if st.Step != StepWatch || st.PausedBy != "" || c.s.Operator.Replicas != 1 || len(h.calls) != calls {
		t.Fatalf("resume: %s %s replicas=%d helm %v: %s", st.Step, st.PausedBy, c.s.Operator.Replicas, h.calls[calls:], st.Message)
	}
	// A pause now holds the new operator, and a long one never rolls back.
	_ = e.Step(context.Background(), fleetTarget, &st, Control{Pause: true})
	if st.PausedBy != "user" || c.s.Operator.Replicas != 0 {
		t.Fatalf("pause after the start: %s replicas=%d", st.PausedBy, c.s.Operator.Replicas)
	}
	t0 = t0.Add(3 * time.Hour)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{Pause: true})
	if contains(h.calls, "rollback rook-ceph") || contains(h.calls, "rollback rook-ceph-cluster") || st.Terminal() {
		t.Fatalf("rolled back after the new operator ran: %v, %s %s", h.calls, st.Phase, st.Reason)
	}
}

// cephOnly leaves Rook's version alone, so the run never holds the operator
// and Rook acts on the CephCluster as soon as it changes.
var cephOnly = gate.Target{CephImage: "quay.io/ceph/ceph:v19.2.5"}

// The process died after the CephCluster changed and before that was saved.
// Undoing the change on resume would downgrade Ceph in the middle of an upgrade.
func TestResumeAfterTheClusterChangedNeverRollsBack(t *testing.T) {
	for name, tc := range map[string]struct {
		owner snapshot.Owner
		later time.Duration
		pause bool
	}{
		"Helm release left pending": {owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"}},
		"past maxDuration":          {owner: snapshot.Owner{Kind: "Helm", Release: "rook-ceph-cluster", Namespace: "rook-ceph"}, later: 13 * time.Hour},
		"patched, past maxDuration": {later: 13 * time.Hour},
		"pause requested":           {later: time.Minute, pause: true},
	} {
		t.Run(name, func(t *testing.T) {
			e, c, h := setup(t)
			now := time.Unix(50000, 0)
			e.Now = func() time.Time { return now }
			e.Cfg.MaxDuration, e.Cfg.MaxPause = 12*time.Hour, 2*time.Hour
			c.s.Cluster.Owner = tc.owner
			c.s.ToolboxImage = "quay.io/ceph/ceph:v19.2.3" // not part of the cluster chart
			st := State{RunID: "run-1"}
			step := func() {
				t.Helper()
				if err := e.Step(context.Background(), cephOnly, &st, Control{Pause: tc.pause && st.Step != ""}); err != nil {
					t.Fatal(err)
				}
			}
			step() // start: now at ApplyCluster
			c.s.Cluster.Image = cephOnly.CephImage
			h.upgradeErr["rook-ceph-cluster"] = errors.New("another operation (install/upgrade/rollback) is in progress")
			now = now.Add(tc.later)

			step()
			if st.Step != StepWatch || st.Terminal() {
				t.Fatalf("resume: %s %s %s: %s", st.Phase, st.Step, st.Reason, st.Message)
			}
			if contains(h.calls, "rollback rook-ceph-cluster") || contains(c.calls, "patch") {
				t.Fatalf("undid the change under a running operator: helm %v, kube %v", h.calls, c.calls)
			}

			step() // the watch: a requested pause holds the operator, lost time does not
			want, replicas := "", int32(1)
			if tc.pause {
				want, replicas = "user", 0
			}
			if st.PausedBy != want || c.s.Operator.Replicas != replicas {
				t.Fatalf("watch: paused by %q, operator replicas %d: %s", st.PausedBy, c.s.Operator.Replicas, st.Message)
			}
			if moved := contains(c.calls, "toolbox "+cephOnly.CephImage); moved == tc.pause {
				t.Fatalf("toolbox moved %v with pause %v: %v", moved, tc.pause, c.calls)
			}
		})
	}
}

// A toolbox that cannot be changed must not keep a live upgrade unwatched.
func TestToolboxFailureDoesNotKeepTheRunFromTheWatch(t *testing.T) {
	e, c, _ := setup(t)
	c.s.ToolboxImage = "quay.io/ceph/ceph:v19.2.3" // not part of the cluster chart
	st := State{RunID: "run-1"}
	step := func(ctl Control) {
		t.Helper()
		if err := e.Step(context.Background(), cephOnly, &st, ctl); err != nil {
			t.Fatal(err)
		}
	}
	step(Control{})
	c.s.Cluster.Image = cephOnly.CephImage
	c.toolboxErr = errors.New("deployments.apps is forbidden")
	step(Control{})
	step(Control{})
	if st.Step != StepWatch || !strings.Contains(st.Message, "forbidden") {
		t.Fatalf("%s %s: %s", st.Phase, st.Step, st.Message)
	}
	step(Control{Pause: true})
	if st.PausedBy != "user" || c.s.Operator.Replicas != 0 {
		t.Fatalf("a pause did not hold the operator: %q, %d replicas", st.PausedBy, c.s.Operator.Replicas)
	}
	step(Control{}) // resumed

	c.toolboxErr = nil
	step(Control{})
	if c.s.ToolboxImage != cephOnly.CephImage || strings.Contains(st.Message, "forbidden") {
		t.Fatalf("not retried: toolbox %s: %s", c.s.ToolboxImage, st.Message)
	}
	n := len(c.calls)
	step(Control{})
	if contains(c.calls[n:], "toolbox "+cephOnly.CephImage) {
		t.Fatal("changed the toolbox again after it had moved")
	}
}

// The run goes on after a failed chart upgrade, but must not hide it, not even
// when the read that follows the failure fails too.
func TestSuccessAfterAFailedApplySaysSo(t *testing.T) {
	for name, readErrs := range map[string]int{"read works": 0, "read fails once": 1} {
		t.Run(name, func(t *testing.T) {
			e, c, h := setup(t)
			st := State{RunID: "run-1"}
			step := func() { _ = e.Step(context.Background(), cephOnly, &st, Control{}) }
			step()
			h.upgradeErr["rook-ceph-cluster"], h.changesOnError = errors.New("CephObjectStore: field is immutable"), true
			c.reads, c.snapshotErrs = 0, readErrs
			step()
			ok, err := os.ReadFile("../ceph/testdata/muted.json") // HEALTH_OK, clean
			if err != nil {
				t.Fatal(err)
			}
			clean, _ := ceph.Parse(ok)
			c.s.Ceph, c.s.Cluster.RunningVersion, c.s.Daemons = &clean, "19.2.5-0", daemons("v1.20.0", "19.2.5-0")
			for i := 0; i < 4 && !st.Terminal(); i++ {
				step()
			}
			if st.Phase != PhaseSucceeded || !strings.Contains(st.Message, "field is immutable") {
				t.Fatalf("%s %s: %s", st.Phase, st.Step, st.Message)
			}
		})
	}
}

// An error that a retry of the same apply got past is not worth a warning.
func TestRetriedApplyDropsTheEarlierError(t *testing.T) {
	e, c, h := setup(t)
	st := State{RunID: "run-1"}
	step := func() { _ = e.Step(context.Background(), cephOnly, &st, Control{}) }
	step()
	h.upgradeErr["rook-ceph-cluster"] = errors.New("connection refused")
	c.reads, c.snapshotErrs = 0, 1
	step() // the CephCluster is untouched, and the read before the rollback fails
	h.upgradeErr["rook-ceph-cluster"] = nil
	step()
	if st.Step != StepWatch || st.ApplyError != "" {
		t.Fatalf("%s, apply error %q", st.Step, st.ApplyError)
	}
}

// A failed chart upgrade can leave the chart's own toolbox behind as well.
func TestWatchMovesTheChartsToolboxAfterAFailedApply(t *testing.T) {
	e, c, h := setup(t)
	c.s.ToolboxImage, c.s.ToolboxOwner = "quay.io/ceph/ceph:v19.2.3", c.s.Cluster.Owner
	st := State{RunID: "run-1"}
	step := func() { _ = e.Step(context.Background(), cephOnly, &st, Control{}) }
	step()
	h.upgradeErr["rook-ceph-cluster"], h.changesOnError = errors.New("CephObjectStore: field is immutable"), true
	step()
	step()
	if c.s.ToolboxImage != cephOnly.CephImage {
		t.Fatalf("toolbox left on %s", c.s.ToolboxImage)
	}
}

// A post-renderer can point the chart's images at a mirror; a toolbox already
// on the target Ceph stays on the image the chart gave it.
func TestWatchKeepsAMirroredToolbox(t *testing.T) {
	e, c, _ := setup(t)
	mirror := "registry.example.com/ceph/ceph:v19.2.5"
	st := State{RunID: "run-1"}
	step := func() { _ = e.Step(context.Background(), cephOnly, &st, Control{}) }
	step()
	c.s.Cluster.Image, c.s.ToolboxImage, c.s.ToolboxOwner = mirror, mirror, c.s.Cluster.Owner
	step()
	step()
	if st.Step != StepWatch || c.s.ToolboxImage != mirror || st.ToolboxPending {
		t.Fatalf("%s, toolbox %s, pending %v", st.Step, c.s.ToolboxImage, st.ToolboxPending)
	}
}

func TestFailedApplyUnderARunningOperator(t *testing.T) {
	for name, changed := range map[string]bool{"CephCluster changed": true, "CephCluster untouched": false} {
		t.Run(name, func(t *testing.T) {
			e, c, h := setup(t)
			st := State{RunID: "run-1"}
			_ = e.Step(context.Background(), cephOnly, &st, Control{})
			h.upgradeErr["rook-ceph-cluster"], h.changesOnError = errors.New("CephObjectStore: field is immutable"), changed
			if err := e.Step(context.Background(), cephOnly, &st, Control{}); err != nil {
				t.Fatal(err)
			}
			rolledBack := contains(h.calls, "rollback rook-ceph-cluster")
			if changed && (rolledBack || st.Step != StepWatch || !strings.Contains(st.Message, "field is immutable")) {
				t.Fatalf("rolled back %v, %s %s: %s", rolledBack, st.Phase, st.Step, st.Message)
			}
			if !changed && (!rolledBack || st.Phase != PhaseFailed || st.Reason != "ApplyFailed" || c.s.Cluster.RunLock != "") {
				t.Fatalf("rolled back %v, %s %s, lock %q: %s", rolledBack, st.Phase, st.Reason, c.s.Cluster.RunLock, st.Message)
			}
		})
	}
}

// The hold record removed by hand with the operator still at 0 is not a
// start: the run holds rather than watching an operator that never started.
func TestMissingHoldRecordIsNotAStart(t *testing.T) {
	e, c, _ := setup(t)
	var st State
	run(t, e, &st, 3) // start, hold, apply: now at StartOperator
	c.s.Operator.PausedReplicas = 0
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if st.Step != StepStartOperator || st.PausedBy != "breaker" {
		t.Fatalf("missing record: %s %s: %s", st.Step, st.PausedBy, st.Message)
	}
}

// A hold before the new operator starts waits for a person however long it
// lasts: it never times out into a rollback.
func TestPrestartHoldNeverTimesOut(t *testing.T) {
	e, c, h := setup(t)
	t0 := time.Unix(60000, 0)
	e.Now = func() time.Time { return t0 }
	e.Cfg.MaxDuration = time.Hour
	var st State
	run(t, e, &st, 2) // start, hold: now at ApplyCluster
	c.s.Operator.Replicas, c.s.Operator.PausedReplicas = 1, 0
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if st.PausedBy != "breaker" {
		t.Fatalf("not held: %s", st.Message)
	}
	t0 = t0.Add(13 * time.Hour)
	c.s.Operator.Replicas = 1 // scaled up by hand again while held
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if st.Terminal() || contains(h.calls, "rollback rook-ceph") || c.s.Operator.Replicas != 0 {
		t.Fatalf("held run: %s %s replicas=%d helm %v", st.Phase, st.Reason, c.s.Operator.Replicas, h.calls)
	}
}

// Another run takes the lock while this one is held: this run ends without
// touching the other run's cluster, past its deadline or not.
func TestStaleRunNeverActsOnAnotherRunsLock(t *testing.T) {
	e, c, h := setup(t)
	t0 := time.Unix(70000, 0)
	e.Now = func() time.Time { return t0 }
	e.Cfg.MaxDuration = time.Hour
	var st State
	run(t, e, &st, 2)
	c.s.Cluster.RunLock, c.s.Operator.RunLock = "run-2", "run-2"
	t0 = t0.Add(13 * time.Hour)
	calls, kcalls := len(h.calls), len(c.calls)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{})
	if len(h.calls) != calls || len(c.calls) != kcalls || st.Reason != "LockLost" || c.s.Cluster.RunLock != "run-2" {
		t.Fatalf("stale run: %s %s helm %v kube %v", st.Phase, st.Reason, h.calls[calls:], c.calls[kcalls:])
	}
}

// The status write that recorded a breaker hold was lost: the replay finds
// the operator held with no record of why, and keeps it held.
func TestLostBreakerHoldWriteStaysHeld(t *testing.T) {
	e, c, st := watching(t)
	c.s.Operator.Replicas, c.s.Operator.ReadyReplicas, c.s.Operator.PausedReplicas = 0, 0, 1
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy != "breaker" || c.s.Operator.Replicas != 0 {
		t.Fatalf("released a hold it had no record of: %s replicas=%d %v", st.PausedBy, c.s.Operator.Replicas, c.calls)
	}
	_ = e.Step(context.Background(), fleetTarget, st, Control{ClearBreaker: true})
	if st.PausedBy != "" || c.s.Operator.Replicas != 1 {
		t.Fatalf("clear did not release it: %s replicas=%d", st.PausedBy, c.s.Operator.Replicas)
	}
}

// Round-2 Important 3: a requester's pause before the new operator starts is bounded.
func TestPrestartPauseIsBounded(t *testing.T) {
	e, c, _ := setup(t)
	t0 := time.Unix(40000, 0)
	e.Now = func() time.Time { return t0 }
	e.Cfg.MaxPause = time.Hour
	var st State
	run(t, e, &st, 3) // start, hold, apply: operator held at 0
	_ = e.Step(context.Background(), fleetTarget, &st, Control{Pause: true})
	if st.PausedBy != "user" {
		t.Fatalf("not paused: %s", st.PausedBy)
	}
	t0 = t0.Add(2 * time.Hour)
	_ = e.Step(context.Background(), fleetTarget, &st, Control{Pause: true})
	if st.Phase != PhaseFailed || st.Reason != "PauseExpired" || c.s.Operator.Image != "docker.io/rook/ceph:v1.20.0" || c.s.Operator.Replicas != 1 {
		t.Fatalf("long pre-start pause: %s %s operator %s x%d", st.Phase, st.Reason, c.s.Operator.Image, c.s.Operator.Replicas)
	}
}

// Round-2 Important 4: a version without the leading v is normalised.
func TestRookVersionIsNormalised(t *testing.T) {
	e, _, h := setup(t)
	target := gate.Target{RookVersion: "1.20.10", CephImage: "quay.io/ceph/ceph:v19.2.7", RotateDaemonKeys: true}
	st := State{RunID: "run-1"}
	for i := 0; i < 2; i++ {
		_ = e.Step(context.Background(), target, &st, Control{})
	}
	if st.Plan.Target.RookVersion != "v1.20.10" || h.c.s.Operator.Image != "docker.io/rook/ceph:v1.20.10" {
		t.Fatalf("version %q, operator %s", st.Plan.Target.RookVersion, h.c.s.Operator.Image)
	}
}

func TestPausedTimeDoesNotCount(t *testing.T) {
	e, c, st := watching(t)
	t0 := time.Unix(50000, 0)
	e.Now = func() time.Time { return t0 }
	start := t0
	st.ClockFrom = &start
	e.Cfg.MaxDuration, e.Cfg.MaxPause = time.Hour, 10*time.Hour
	t0 = t0.Add(30 * time.Minute)
	_ = e.Step(context.Background(), fleetTarget, st, Control{Pause: true})
	t0 = t0.Add(3 * time.Hour)
	_ = e.Step(context.Background(), fleetTarget, st, Control{Pause: true})
	t0 = t0.Add(time.Minute)
	_ = e.Step(context.Background(), fleetTarget, st, Control{}) // resume
	_ = e.Step(context.Background(), fleetTarget, st, Control{})
	if st.PausedBy == "breaker" {
		t.Fatalf("a 3h pause counted toward maxDuration: %s", st.Message)
	}
	_ = c
}

func contains(list []string, s string) bool { return index(list, s) >= 0 }

func index(list []string, s string) int {
	for i, x := range list {
		if x == s {
			return i
		}
	}
	return -1
}
