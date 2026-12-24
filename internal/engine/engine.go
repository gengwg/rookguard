// Package engine runs a storage upgrade as a sequence of idempotent steps,
// recording progress in a State so a later call can continue where an
// earlier one stopped. The CLI drives it in one process; the controller
// drives it step by step and saves the State to the request's status after
// every step.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"

	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/kube"
	"github.com/gengwg/rookguard/internal/snapshot"
	"github.com/gengwg/rookguard/internal/version"
)

// Config is everything an upgrade needs besides the target.
type Config struct {
	Gates    gate.Gates   `json:"gates"`
	Options  gate.Options `json:"-"`
	Releases Releases     `json:"releases"`
	Smoke    SmokeSpec    `json:"smoke"`
	// MaxDuration bounds a run, counted from its start or its last breaker
	// clear, not while a person holds it paused. Before the new operator
	// starts, running past it rolls back (a held run stays held); after, it
	// holds the operator like the breaker does.
	MaxDuration time.Duration `json:"maxDuration,omitempty"`
	// MaxPause bounds a requester's pause. Past it the pause becomes a
	// breaker hold that only an admin can clear: an operator held at 0 does
	// no mon failover or OSD replacement.
	MaxPause time.Duration `json:"maxPause,omitempty"`
}

// Phase of a run.
type Phase string

const (
	PhasePending   Phase = "Pending"
	PhaseRejected  Phase = "Rejected"
	PhaseRunning   Phase = "Running"
	PhasePaused    Phase = "Paused"
	PhaseSucceeded Phase = "Succeeded"
	PhaseFailed    Phase = "Failed"
)

// State is a run's progress. Its zero value is a run that has not started.
type State struct {
	// RunID names the run in rookguard's lock; set by the caller.
	RunID      string         `json:"runID,omitempty"`
	Phase      Phase          `json:"phase,omitempty"`
	Reason     string         `json:"reason,omitempty"`
	Message    string         `json:"message,omitempty"`
	Step       string         `json:"step,omitempty"`
	Plan       *Plan          `json:"plan,omitempty"`
	Findings   []gate.Finding `json:"findings,omitempty"`
	StartedAt  *time.Time     `json:"startedAt,omitempty"`
	FinishedAt *time.Time     `json:"finishedAt,omitempty"`
	// ClockFrom is when MaxDuration is counted from: the start, then each breaker clear.
	ClockFrom *time.Time `json:"clockFrom,omitempty"`
	// Baseline, for rollback before the operator starts: the deployed
	// revisions to return to, and the latest revisions at the start, after
	// which any revision (failed ones included) is this run's.
	OperatorRevision      int    `json:"operatorRevision,omitempty"`
	OperatorLatest        int    `json:"operatorLatest,omitempty"`
	ClusterRevision       int    `json:"clusterRevision,omitempty"`
	ClusterLatest         int    `json:"clusterLatest,omitempty"`
	BaselineOperatorImage string `json:"baselineOperatorImage,omitempty"`
	// ClusterSpecBefore is the CephCluster spec fields a patch changes, for rollback.
	ClusterSpecBefore map[string]any `json:"clusterSpecBefore,omitempty"`
	Breaker           gate.Breaker   `json:"breaker,omitempty"`
	// PausedBy is "breaker" or "user" while paused.
	PausedBy        string         `json:"pausedBy,omitempty"`
	PausedSince     *time.Time     `json:"pausedSince,omitempty"`
	Progress        *gate.Progress `json:"progress,omitempty"`
	Pending         []string       `json:"pending,omitempty"`
	CephReadFails   int            `json:"cephReadFails,omitempty"`
	ToolboxRestarts int            `json:"toolboxRestarts,omitempty"`
	// Muted lists health checks rookguard muted to unstick Rook; removed at the end.
	Muted []string `json:"muted,omitempty"`
	// ApplyError is a failed cluster change the run went on from, because the
	// running operator already had it.
	ApplyError string `json:"applyError,omitempty"`
	// ToolboxPending is true while the watch still has to move the toolbox.
	ToolboxPending bool `json:"toolboxPending,omitempty"`
	// Locked is true while this run holds rookguard's lock.
	Locked bool `json:"locked,omitempty"`
}

// muteFor is how long a mute lasts; Rook stalling again after it lapses mutes again.
const muteFor = "2h"

// Terminal reports whether the run has ended.
func (s State) Terminal() bool {
	return s.Phase == PhaseRejected || s.Phase == PhaseSucceeded || s.Phase == PhaseFailed
}

// Cluster is what the engine needs from the Kubernetes side (kube.Client).
type Cluster interface {
	Snapshot(ctx context.Context) (snapshot.Snapshot, error)
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	PatchCephCluster(ctx context.Context, spec map[string]any) error
	SetToolboxImage(ctx context.Context, image string) error
	RestartToolbox(ctx context.Context) error
	WaitOperator(ctx context.Context, want int32, imageSuffix string, timeout time.Duration) error
	Lock(ctx context.Context, runID string) error
	Unlock(ctx context.Context, runID string, force bool) error
	Clientset() kubernetes.Interface
	// Ceph runs a ceph command in the toolbox.
	Ceph(ctx context.Context, args ...string) ([]byte, error)
}

// Charts is what the engine needs from Helm (helmx.Helm).
type Charts interface {
	Current(r helmx.Release) (helmx.Info, error)
	Latest(r helmx.Release) (int, error)
	Upgrade(ctx context.Context, r helmx.Release, chartVersion string, set map[string]any) (int, error)
	Rollback(r helmx.Release, revision int) error
}

var (
	_ Cluster = (*kube.Client)(nil)
	_ Charts  = helmx.Helm{}
)

// Engine runs one upgrade on one cluster.
type Engine struct {
	K   Cluster
	H   Charts
	Cfg Config
	Log *slog.Logger
	Now func() time.Time
}

func (e *Engine) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now().UTC()
}

func (e *Engine) log() *slog.Logger {
	if e.Log != nil {
		return e.Log
	}
	return slog.Default()
}

// Check reads the cluster and runs the preflight gates and the plan, changing nothing.
func (e *Engine) Check(ctx context.Context, t gate.Target) (snapshot.Snapshot, []gate.Finding, *Plan, error) {
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		return s, nil, nil, err
	}
	fs := gate.Preflight(s, t, e.Cfg.Gates, e.Cfg.Options)
	if f := gate.Worst(fs); f != nil && f.Verdict == gate.Reject {
		return s, fs, nil, nil
	}
	chartVer := ""
	release := func(r helmx.Release) (helmx.Info, bool) {
		info, err := e.H.Current(r)
		if err != nil {
			fs = append(fs, gate.Finding{Gate: "HelmRelease", Reason: "HelmReleaseUnreadable", Verdict: gate.Reject, Message: err.Error()})
			return info, false
		}
		if strings.HasPrefix(info.LatestStatus, "pending") {
			fs = append(fs, gate.Finding{Gate: "HelmRelease", Reason: "HelmReleasePending", Verdict: gate.Wait, Message: fmt.Sprintf("release %s/%s has a %s revision", r.Namespace, r.Name, info.LatestStatus)})
		}
		return info, true
	}
	if s.Cluster.Owner.Kind == "Helm" || e.Cfg.Releases.Cluster != nil {
		info, ok := release(releaseFor(e.Cfg.Releases.Cluster, s.Cluster.Owner, "rook-ceph-cluster"))
		if !ok {
			return s, fs, nil, nil
		}
		chartVer = info.ChartVersion
	}
	p, err := MakePlan(s, t, e.Cfg.Releases, chartVer)
	if err != nil {
		return s, fs, nil, err
	}
	p.Smoke = e.Cfg.Smoke.RBDStorageClass != "" || e.Cfg.Smoke.CephFSStorageClass != ""
	if p.OperatorChange {
		if _, ok := release(*p.OperatorRelease); !ok {
			return s, fs, nil, nil
		}
	}
	return s, fs, &p, nil
}

// Control carries a person's instructions into a step.
type Control struct {
	// Pause asks the run to hold the operator at 0 until it is false again.
	Pause bool
	// ClearBreaker lets a run the breaker held continue.
	ClearBreaker bool
}

// Step advances the run by one step and returns. It is safe to call again
// with the same State after an error, a crash or a cancelled context: each
// step checks what is already done, and a cancelled context never counts as
// a failure.
func (e *Engine) Step(ctx context.Context, t gate.Target, st *State, c Control) error {
	if st.Terminal() {
		return nil
	}
	if st.Plan == nil {
		return e.start(ctx, t, st)
	}
	st.Plan.RefreshReleases(e.Cfg.Releases)
	if st.Step == StepWatch || st.Step == StepVerify {
		if st.Step == StepWatch {
			return e.watch(ctx, st, c)
		}
		return e.verify(ctx, st)
	}

	// Before the new operator runs. Rollback is only reachable once this run
	// is known to own the cluster and, past the hold, the operator is held
	// at 0 on the target version; a hold never times out into one.
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		return err
	}
	if e.lockLost(st, s) {
		return nil
	}
	if st.PausedBy == "breaker" {
		if !c.ClearBreaker {
			if s.Operator.PausedReplicas == 0 || s.Operator.Replicas > 0 {
				if err := e.K.Pause(ctx); err != nil {
					return err
				}
			}
			st.Phase, st.Message = PhasePaused, "held: "+st.Breaker.Reason+"; an admin must look, then clear it, or abandon the run with `rookguard unlock` (what it applied stays, the operator stays at 0)"
			return nil
		}
		now := e.now()
		st.Breaker, st.PausedBy, st.ClockFrom = gate.Breaker{}, "", &now
	}
	if st.Step == StepStartOperator && imageIs(s.Operator.Image, st.Plan.Target.RookVersion) && s.Operator.Replicas > 0 {
		// An earlier attempt at this step started the new operator and was
		// interrupted before it was recorded. There is no way back from here.
		st.Step, st.Message = StepWatch, "the new operator is already running on "+st.Plan.Target.RookVersion+"; watching, the breaker applies"
		return nil
	}
	if e.underWay(st, s, nil) {
		return nil
	}
	if why := e.preconditionLost(st, s); why != "" {
		return e.hold(ctx, st, "cannot continue "+st.Step+": "+why)
	}
	if c.Pause || s.Operator.PauseRequested {
		now := e.now()
		if st.PausedBy != "user" {
			st.PausedSince = &now
		}
		if e.Cfg.MaxPause > 0 && st.PausedSince != nil && now.Sub(*st.PausedSince) > e.Cfg.MaxPause {
			// Nothing irreversible has happened yet, so the safe end is to undo it.
			return e.rollback(ctx, st, "PauseExpired", fmt.Errorf("paused before %s longer than %s", st.Step, e.Cfg.MaxPause))
		}
		st.PausedBy, st.Phase, st.Message = "user", PhasePaused, "paused on request before "+st.Step+"; nothing changes until it is released"
		return nil
	}
	if st.PausedBy == "user" {
		e.unpause(st)
	}
	if e.timedOut(st) {
		return e.rollback(ctx, st, "Timeout", fmt.Errorf("not past %s within %s", st.Step, e.Cfg.MaxDuration))
	}
	switch st.Step {
	case StepHoldOperator:
		return e.holdOperator(ctx, st, s)
	case StepApplyCluster:
		return e.applyCluster(ctx, st, s)
	case StepStartOperator:
		return e.startOperator(ctx, st)
	}
	return fmt.Errorf("unknown step %q", st.Step)
}

// unpause ends a requester's pause; the paused time does not count toward MaxDuration.
func (e *Engine) unpause(st *State) {
	if st.PausedSince != nil && st.ClockFrom != nil {
		shifted := st.ClockFrom.Add(e.now().Sub(*st.PausedSince))
		st.ClockFrom = &shifted
	}
	st.PausedBy, st.PausedSince, st.Phase = "", nil, PhaseRunning
}

// lockLost ends a run that no longer holds rookguard's lock, changing
// nothing: whoever took the lock (another run, or a person with `rookguard
// unlock`) owns the operator and the cluster now. A lost status write that
// replays a step after this run already finished ends here too.
func (e *Engine) lockLost(st *State, s snapshot.Snapshot) bool {
	if s.Cluster.RunLock == st.RunID && s.Operator.RunLock == st.RunID {
		return false
	}
	msg := fmt.Sprintf("the lock is held by %q and %q, not this run %q; this run changes nothing more", s.Cluster.RunLock, s.Operator.RunLock, st.RunID)
	if len(st.Muted) > 0 {
		msg += "; its health mutes (" + strings.Join(st.Muted, ", ") + ") lapse within " + muteFor
	}
	e.log().Error("upgrade stopped", "run", st.RunID, "reason", "LockLost", "message", msg)
	now := e.now()
	st.Locked, st.Muted = false, nil
	st.Phase, st.Reason, st.Message, st.FinishedAt = PhaseFailed, "LockLost", msg, &now
	return true
}

// preconditionLost checks, before a step that changes the cluster, that the
// world is still the one the previous step left: after the hold the
// operator is at 0 on the target version with the hold record. Anything
// else (a person releasing the hold by hand, or changing the operator) must
// not be acted on.
func (e *Engine) preconditionLost(st *State, s snapshot.Snapshot) string {
	if st.Plan.OperatorChange && (st.Step == StepApplyCluster || st.Step == StepStartOperator) {
		if s.Operator.Replicas != 0 || s.Operator.PausedReplicas == 0 {
			return fmt.Sprintf("the operator should be held at 0 but has %d replicas (hold record %v)", s.Operator.Replicas, s.Operator.PausedReplicas > 0)
		}
		if !imageIs(s.Operator.Image, st.Plan.Target.RookVersion) {
			return fmt.Sprintf("the operator is on %s, not %s", s.Operator.Image, st.Plan.Target.RookVersion)
		}
	}
	return ""
}

// underWay moves a run that keeps Rook's version on to the watch once the
// CephCluster has changed, and reports whether it did. Such a run never holds
// the operator, so Rook acts on the change at once, and undoing it would
// downgrade Ceph in the middle of an upgrade. cause is the failure that led
// here; without one, an earlier attempt was interrupted before it was recorded.
func (e *Engine) underWay(st *State, s snapshot.Snapshot, cause error) bool {
	p := st.Plan
	if p.OperatorChange || (s.Cluster.Image == p.From["ceph"] && fmt.Sprint(s.Cluster.SpecKeyGeneration) == p.From["keyGeneration"]) {
		return false
	}
	now := e.now()
	st.Step, st.ClockFrom = StepWatch, &now // the time lost does not count toward MaxDuration
	st.ToolboxPending = true
	st.Message = "the CephCluster has changed and the running operator acts on it; watching (no rollback from here)"
	if cause != nil {
		st.Message += ": " + cause.Error()
		e.log().Warn("the cluster change failed, but the running operator already has it; watching", "run", st.RunID, "err", cause)
	}
	return true
}

func (e *Engine) timedOut(st *State) bool {
	if e.Cfg.MaxDuration <= 0 || st.PausedBy == "user" {
		return false
	}
	from := st.ClockFrom
	if from == nil {
		from = st.StartedAt
	}
	return from != nil && e.now().Sub(*from) > e.Cfg.MaxDuration
}

// start runs preflight, records every baseline, takes the lock, and only
// then marks the run started. It changes nothing in the cluster but the lock.
func (e *Engine) start(ctx context.Context, t gate.Target, st *State) error {
	if st.RunID == "" {
		return errors.New("a run needs a RunID")
	}
	e.Cfg.Options.RunID = st.RunID
	s, fs, p, err := e.Check(ctx, t)
	if err != nil {
		st.Phase, st.Reason, st.Message = PhasePending, "CheckFailed", err.Error()
		return err
	}
	st.Findings = fs
	if f := gate.Worst(fs); f != nil {
		if f.Verdict == gate.Reject {
			e.finish(ctx, st, PhaseRejected, f.Reason, f.Message, false)
		} else {
			st.Phase, st.Reason, st.Message = PhasePending, f.Reason, f.Message
		}
		return nil
	}

	var opRev, opLatest, clRev, clLatest int
	if p.ClusterMode == "helm" {
		info, err := e.H.Current(*p.ClusterRelease)
		if err != nil {
			return err
		}
		if clLatest, err = e.H.Latest(*p.ClusterRelease); err != nil {
			return err
		}
		clRev = info.Revision
	}
	if p.OperatorChange {
		info, err := e.H.Current(*p.OperatorRelease)
		if err != nil {
			return err
		}
		if opLatest, err = e.H.Latest(*p.OperatorRelease); err != nil {
			return err
		}
		opRev = info.Revision
	}
	if err := e.K.Lock(ctx, st.RunID); err != nil {
		if errors.Is(err, kube.ErrLocked) {
			st.Phase, st.Reason, st.Message = PhasePending, "RunInProgress", err.Error()
			return nil
		}
		return err
	}

	now := e.now()
	st.Locked = true
	st.StartedAt, st.ClockFrom = &now, &now
	st.Plan = p
	st.Phase, st.Reason = PhaseRunning, ""
	st.BaselineOperatorImage = s.Operator.Image
	st.ClusterRevision, st.ClusterLatest = clRev, clLatest
	st.OperatorRevision, st.OperatorLatest = opRev, opLatest
	if p.ClusterMode == "patch" {
		st.ClusterSpecBefore = specBefore(s, p.ClusterSpec)
	}
	st.Step = p.Steps[0]
	st.Message = "started: " + strings.Join(p.Steps, ", ")
	e.log().Info("upgrade started", "run", st.RunID, "plan", p.Steps, "keyGeneration", p.Target.KeyGeneration)
	return nil
}

// specBefore records the current values of the fields a patch will change.
func specBefore(s snapshot.Snapshot, change map[string]any) map[string]any {
	before := map[string]any{}
	if _, ok := change["cephVersion"]; ok {
		before["cephVersion"] = map[string]any{"image": s.Cluster.Image}
	}
	if _, ok := change["security"]; ok {
		daemon := map[string]any{"keyRotationPolicy": nil, "keyGeneration": nil}
		if s.Cluster.SpecRotationPolicy != "" {
			daemon["keyRotationPolicy"] = s.Cluster.SpecRotationPolicy
			daemon["keyGeneration"] = s.Cluster.SpecKeyGeneration
		}
		before["security"] = map[string]any{"cephx": map[string]any{"daemon": daemon}}
	}
	return before
}

// stepFailed handles a failed step: a cancelled context stops without
// changing the state, so the step is retried; anything else rolls back.
func (e *Engine) stepFailed(ctx context.Context, st *State, reason string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !st.Plan.OperatorChange {
		// Kept now: the reads in rollback can fail, and the retry would not know.
		st.ApplyError = err.Error()
	}
	return e.rollback(ctx, st, reason, err)
}

func (e *Engine) holdOperator(ctx context.Context, st *State, s snapshot.Snapshot) error {
	p := st.Plan
	// Scale to 0 first so the new chart cannot start the new operator, even
	// if a chart ignores scaleDownOperator.
	if err := e.K.Pause(ctx); err != nil {
		return e.stepFailed(ctx, st, "HoldFailed", err)
	}
	if _, err := e.H.Upgrade(ctx, *p.OperatorRelease, p.Target.RookVersion, p.OperatorValues(true)); err != nil {
		return e.stepFailed(ctx, st, "HoldFailed", err)
	}
	if err := e.K.WaitOperator(ctx, 0, p.Target.RookVersion, 5*time.Minute); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		after, serr := e.K.Snapshot(ctx)
		if serr != nil {
			return e.stepFailed(ctx, st, "HoldFailed", serr)
		}
		if !imageIs(after.Operator.Image, p.Target.RookVersion) {
			return e.stepFailed(ctx, st, "HoldFailed", fmt.Errorf("operator image is %s after the chart upgrade, want %s", after.Operator.Image, p.Target.RookVersion))
		}
		// The image is right but the chart set replicas back: hold it again.
		if err := e.K.Pause(ctx); err != nil {
			return e.stepFailed(ctx, st, "HoldFailed", err)
		}
		if err := e.K.WaitOperator(ctx, 0, p.Target.RookVersion, 2*time.Minute); err != nil {
			return e.stepFailed(ctx, st, "HoldFailed", err)
		}
	}
	st.Step, st.Message = StepApplyCluster, "operator held at 0 on "+p.Target.RookVersion+" (CRDs and RBAC updated)"
	return nil
}

func imageIs(image, ver string) bool {
	got, err1 := version.FromImage(image)
	want, err2 := version.Parse(ver)
	return err1 == nil && err2 == nil && got == want
}

// sameVersion compares tags only: a mirror serves the same version under another name.
func sameVersion(a, b string) bool {
	va, err1 := version.FromImage(a)
	vb, err2 := version.FromImage(b)
	return err1 == nil && err2 == nil && va == vb
}

func (e *Engine) applyCluster(ctx context.Context, st *State, before snapshot.Snapshot) error {
	p := st.Plan
	if p.ClusterMode == "helm" {
		if _, err := e.H.Upgrade(ctx, *p.ClusterRelease, p.ClusterChartVersion, p.ClusterValues); err != nil {
			return e.stepFailed(ctx, st, "ApplyFailed", err)
		}
	} else if err := e.K.PatchCephCluster(ctx, p.ClusterSpec); err != nil {
		return e.stepFailed(ctx, st, "ApplyFailed", err)
	}
	if err := e.moveToolbox(ctx, p, before); err != nil {
		return e.stepFailed(ctx, st, "ApplyFailed", err)
	}
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		return err
	}
	if p.Target.CephImage != "" && s.Cluster.Image != p.Target.CephImage {
		return e.stepFailed(ctx, st, "ApplyFailed", fmt.Errorf("CephCluster image reads back %q", s.Cluster.Image))
	}
	if p.Target.RotateDaemonKeys && (s.Cluster.SpecKeyGeneration != p.Target.KeyGeneration || s.Cluster.SpecRotationPolicy != "KeyGeneration") {
		return e.stepFailed(ctx, st, "ApplyFailed", fmt.Errorf("CephCluster key rotation reads back policy %q generation %d (the CRD may predate the field)", s.Cluster.SpecRotationPolicy, s.Cluster.SpecKeyGeneration))
	}
	if p.OperatorChange {
		st.Step, st.Message = StepStartOperator, "CephCluster updated; operator still held"
	} else {
		st.Step, st.Message, st.ApplyError = StepWatch, "CephCluster updated; the operator is reconciling", ""
	}
	return nil
}

// moveToolbox puts the toolbox on the target Ceph when the cluster chart does
// not: nothing else moves it, and an old client cannot authenticate once the
// admin key is AES256K.
func (e *Engine) moveToolbox(ctx context.Context, p *Plan, s snapshot.Snapshot) error {
	if p.Target.CephImage == "" {
		return nil
	}
	if p.ClusterMode == "helm" && (s.ToolboxImage == "" || s.ToolboxOwner.Release == p.ClusterRelease.Name) {
		return nil
	}
	return e.K.SetToolboxImage(ctx, p.Target.CephImage)
}

// startOperator is the point of no return. Whatever happens once the new
// operator may be running, the run goes on to the watch, where the breaker
// applies; it never ends unwatched.
func (e *Engine) startOperator(ctx context.Context, st *State) error {
	p := st.Plan
	if _, err := e.H.Upgrade(ctx, *p.OperatorRelease, p.Target.RookVersion, p.OperatorValues(false)); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s, serr := e.K.Snapshot(ctx)
		if serr != nil {
			return serr // retry: whether the operator runs is unknown
		}
		if s.Operator.Replicas == 0 && s.Operator.ReadyReplicas == 0 {
			return e.rollback(ctx, st, "StartFailed", err)
		}
		st.Step, st.Message = StepWatch, "the operator chart upgrade reported an error but the operator is running; watching (no rollback from here): "+err.Error()
		return nil
	}
	// Helm set the replicas; drop the pause record so Resume never acts on it later.
	if err := e.K.Resume(ctx); err != nil {
		return err // retry the idempotent step
	}
	if err := e.K.WaitOperator(ctx, 1, p.Target.RookVersion, 10*time.Minute); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		st.Step, st.Message = StepWatch, "operator not ready on "+p.Target.RookVersion+" within 10m; watching, the breaker applies: "+err.Error()
		return nil
	}
	st.Step, st.Message = StepWatch, "operator running on "+p.Target.RookVersion+"; rolling restart under way"
	return nil
}

// rollback undoes the cluster change and then the operator hold. It is only
// called before the new operator runs, and goes on to the watch instead when
// the operator was never held and already has the change. The old operator
// must not run unless the cluster change is undone: it would rotate to the old
// key type. It runs on its own context, so a cancelled caller does not leave
// it half done.
func (e *Engine) rollback(ctx context.Context, st *State, reason string, cause error) error {
	if !st.Plan.OperatorChange {
		s, err := e.K.Snapshot(ctx)
		if err != nil {
			return err // retry: whether the operator has the change is unknown
		}
		if e.underWay(st, s, cause) {
			return nil
		}
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Minute)
	defer cancel()
	p := st.Plan
	var errs []string
	undo := func(r *helmx.Release, baseline, latestAtStart int) bool {
		latest, err := e.H.Latest(*r)
		if err != nil {
			errs = append(errs, err.Error())
			return false
		}
		if latest <= latestAtStart {
			return true
		}
		if err := e.H.Rollback(*r, baseline); err != nil {
			errs = append(errs, err.Error())
			return false
		}
		return true
	}

	clusterUndone := true
	if p.ClusterMode == "helm" && st.ClusterRevision > 0 {
		clusterUndone = undo(p.ClusterRelease, st.ClusterRevision, st.ClusterLatest)
	} else if p.ClusterMode == "patch" && st.ClusterSpecBefore != nil && st.Step != StepHoldOperator {
		if err := e.K.PatchCephCluster(rctx, st.ClusterSpecBefore); err != nil {
			errs = append(errs, err.Error())
			clusterUndone = false
		}
	}
	if !clusterUndone {
		_ = e.K.Pause(rctx)
		e.fail(rctx, st, reason+"RollbackIncomplete", fmt.Sprintf("%s; the cluster change could not be undone, so the operator stays held at 0 and its chart was not rolled back: %s", cause, strings.Join(errs, "; ")), true)
		return nil
	}
	if p.OperatorChange && st.OperatorRevision > 0 {
		undo(p.OperatorRelease, st.OperatorRevision, st.OperatorLatest)
	}
	// Let the operator run again only on the baseline image, and only if
	// every step above worked.
	s, err := e.K.Snapshot(rctx)
	switch {
	case err != nil:
		_ = e.K.Pause(rctx)
		errs = append(errs, "cannot confirm the operator image, so it stays held at 0: "+err.Error())
	case p.OperatorChange && s.Operator.Image != st.BaselineOperatorImage:
		_ = e.K.Pause(rctx)
		errs = append(errs, fmt.Sprintf("operator is on %s, not the baseline %s; held at 0", s.Operator.Image, st.BaselineOperatorImage))
	case len(errs) > 0:
		_ = e.K.Pause(rctx)
		errs = append(errs, "operator held at 0")
	default:
		if err := e.K.Resume(rctx); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		e.fail(rctx, st, reason+"RollbackIncomplete", fmt.Sprintf("%s; rollback incomplete: %s", cause, strings.Join(errs, "; ")), true)
		return nil
	}
	e.fail(rctx, st, reason, fmt.Sprintf("%s; rolled back", cause), false)
	return nil
}

// hold stops the rollout and waits for a person, as the breaker does.
func (e *Engine) hold(ctx context.Context, st *State, why string) error {
	if err := e.K.Pause(ctx); err != nil {
		return err
	}
	st.PausedBy, st.Phase, st.PausedSince = "breaker", PhasePaused, nil
	st.Breaker.Reason = why
	st.Message = "held: " + why + "; operator at 0 until an admin clears it"
	e.log().Warn("holding the rollout", "run", st.RunID, "why", why)
	return nil
}

func (e *Engine) watch(ctx context.Context, st *State, c Control) error {
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		st.Message = "read failed: " + err.Error()
		return err
	}
	if e.lockLost(st, s) {
		return nil
	}
	if s.Ceph == nil {
		st.CephReadFails++
		// The admin key rotates mid-run; the toolbox's copy stops working
		// until the pod restarts. Restart it after two failed reads in a row.
		if st.CephReadFails >= 2 && st.ToolboxRestarts < 3 && authFailure(s.CephErr) {
			if err := e.K.RestartToolbox(ctx); err == nil {
				st.ToolboxRestarts++
				st.CephReadFails = 0
				st.Message = "restarted the toolbox to pick up the rotated admin key"
				return nil
			}
		}
	} else {
		st.CephReadFails = 0
	}
	pr := gate.ProgressOf(s)
	st.Progress = &pr

	cleared := false
	if st.PausedBy == "breaker" {
		if !c.ClearBreaker {
			// The hold lasts until a person clears it, whoever scaled the operator up.
			if s.Operator.PausedReplicas == 0 || s.Operator.Replicas > 0 {
				if err := e.K.Pause(ctx); err != nil {
					return err
				}
			}
			st.Phase, st.Message = PhasePaused, "held by the breaker: "+st.Breaker.Reason+"; an admin must clear it"
			return nil
		}
		now := e.now()
		st.Breaker, st.PausedBy, st.ClockFrom = gate.Breaker{}, "", &now
		cleared = true
	}
	if c.Pause || s.Operator.PauseRequested {
		now := e.now()
		if st.PausedBy != "user" {
			st.PausedSince = &now
		}
		if e.Cfg.MaxPause > 0 && st.PausedSince != nil && now.Sub(*st.PausedSince) > e.Cfg.MaxPause {
			return e.hold(ctx, st, fmt.Sprintf("paused longer than %s", e.Cfg.MaxPause))
		}
		if s.Operator.PausedReplicas == 0 || s.Operator.Replicas > 0 {
			if err := e.K.Pause(ctx); err != nil {
				return err
			}
		}
		st.PausedBy, st.Phase, st.Message = "user", PhasePaused, "paused on request; nothing is undone"
		return nil
	}
	if s.Operator.PausedReplicas > 0 {
		// A hold this run has no record of (its status write was lost) stays
		// a hold; only a user pause or a cleared hold is released here.
		if !cleared && st.PausedBy != "user" && s.Operator.Replicas == 0 {
			return e.hold(ctx, st, "found the operator held at 0 with no record of a pause (a lost status write?)")
		}
		if err := e.K.Resume(ctx); err != nil {
			return err
		}
		e.unpause(st)
		st.Message = "resumed"
		return nil
	}
	if st.PausedBy == "user" {
		e.unpause(st)
	}

	if e.timedOut(st) {
		return e.hold(ctx, st, fmt.Sprintf("not finished within %s", e.Cfg.MaxDuration))
	}

	// Mute the expected checks only when nothing else is wrong; otherwise
	// the breaker decides.
	if stuck := gate.StuckOnExpectedErr(s, e.Cfg.Gates); len(stuck) > 0 && len(gate.Problems(s, e.Cfg.Gates)) == 0 {
		for _, check := range stuck {
			if _, err := e.K.Ceph(ctx, "health", "mute", check, muteFor, "--sticky"); err != nil {
				return fmt.Errorf("mute %s: %w", check, err)
			}
			if !slices.Contains(st.Muted, check) {
				st.Muted = append(st.Muted, check)
			}
		}
		st.Phase = PhaseRunning
		st.Message = fmt.Sprintf("Rook refused to continue at HEALTH_ERR from the expected checks %s (it does after an operator restart mid-upgrade); muted them for %s so it continues", strings.Join(stuck, ", "), muteFor)
		e.log().Warn("unsticking Rook", "run", st.RunID, "muted", stuck)
		return nil
	}

	if tripped, reason := st.Breaker.Observe(s, e.Cfg.Gates); tripped {
		return e.hold(ctx, st, "breaker tripped "+reason)
	}

	// After the pause and the breaker, so that a toolbox that cannot be
	// changed never keeps the upgrade unwatched.
	var toolbox string
	if st.ToolboxPending {
		// Whoever owns it: the chart upgrade that should have moved the chart's
		// own toolbox may be the one that failed.
		var err error
		if image := st.Plan.Target.CephImage; image != "" && !sameVersion(s.ToolboxImage, image) {
			err = e.K.SetToolboxImage(ctx, image)
		}
		if err != nil {
			toolbox = "; cannot move the toolbox to the new Ceph, retrying: " + err.Error()
		} else {
			st.ToolboxPending = false
		}
	}

	st.Pending = gate.Done(s, st.Plan.Target)
	if len(st.Pending) == 0 {
		st.Step, st.Message = StepVerify, "target reached; running the volume smoke test"
		return nil
	}
	st.Phase = PhaseRunning
	if pr == (gate.Progress{}) {
		// Nothing left to count, or nothing readable: say what is missing.
		st.Message = "waiting: " + strings.Join(st.Pending, "; ") + toolbox
		return nil
	}
	st.Message = fmt.Sprintf("in progress: %d service keys on the old type, %d OSDs down, %d PGs not clean", pr.ServiceKeysLeft, pr.OSDsDown, pr.PGsNotClean) + toolbox
	return nil
}

func authFailure(msg string) bool {
	for _, s := range []string{"handle_auth_bad_method", "errno 13", "permission denied"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

func (e *Engine) verify(ctx context.Context, st *State) error {
	if err := e.unmute(ctx, st); err != nil {
		return err
	}
	if err := e.Smoke(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.fail(ctx, st, "SmokeTestFailed", err.Error(), false)
		return nil
	}
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		return err
	}
	if p := gate.Done(s, st.Plan.Target); len(p) > 0 {
		st.Step, st.Pending = StepWatch, p
		return nil
	}
	msg := "done"
	if v, err := version.Parse(s.Cluster.RunningVersion); err == nil {
		msg = fmt.Sprintf("done: Ceph %s, Rook %s", v, s.Operator.Image)
	}
	if st.Plan.Target.RotateDaemonKeys {
		msg += fmt.Sprintf(", daemon keys at generation %d", st.Plan.Target.KeyGeneration)
	}
	if st.ApplyError != "" {
		msg += "; the cluster change had reported an error, check it: " + st.ApplyError
	}
	if st.ToolboxPending {
		msg += "; the toolbox is still on the old Ceph image"
	}
	e.finish(ctx, st, PhaseSucceeded, "", msg, false)
	return nil
}

// unmute removes the mutes rookguard set, only those Ceph still lists, so a
// repeated call (after a crash) is a no-op.
func (e *Engine) unmute(ctx context.Context, st *State) error {
	if len(st.Muted) == 0 {
		return nil
	}
	s, err := e.K.Snapshot(ctx)
	if err != nil {
		return err
	}
	if s.Ceph == nil {
		return fmt.Errorf("cannot read ceph status to remove mutes: %s", s.CephErr)
	}
	for _, check := range st.Muted {
		if s.Ceph.Muted(check) {
			if _, err := e.K.Ceph(ctx, "health", "unmute", check); err != nil {
				return fmt.Errorf("unmute %s: %w", check, err)
			}
		}
	}
	st.Muted = nil
	return nil
}

func (e *Engine) fail(ctx context.Context, st *State, reason, msg string, keepLock bool) {
	e.log().Error("upgrade failed", "run", st.RunID, "reason", reason, "message", msg)
	e.finish(ctx, st, PhaseFailed, reason, msg, keepLock)
}

// finish ends the run. Leftover mutes are removed and the lock released,
// unless the run leaves the operator held: then the lock stays, so no other
// run starts until a person has looked (`rookguard unlock`).
func (e *Engine) finish(ctx context.Context, st *State, phase Phase, reason, msg string, keepLock bool) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if len(st.Muted) > 0 {
		if err := e.unmute(cctx, st); err != nil {
			msg += "; mutes left in place (" + strings.Join(st.Muted, ", ") + "): " + err.Error()
		}
	}
	if st.Locked && !keepLock {
		if err := e.K.Unlock(cctx, st.RunID, false); err != nil {
			msg += "; lock not released: " + err.Error()
		} else {
			st.Locked = false
		}
	}
	now := e.now()
	st.Phase, st.Reason, st.Message, st.FinishedAt = phase, reason, msg, &now
}
