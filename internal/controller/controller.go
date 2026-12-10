// Package controller runs StorageUpgrade requests in the cluster. A platform
// team writes a StorageUpgradePolicy per Ceph cluster (what may change, the
// gates, the Helm releases); anyone allowed to create StorageUpgrades in a
// permitted namespace can then request an upgrade, choose a window, and pause
// it. Every pass reads the requests, advances each by one step of the
// engine, and writes the engine's state to the request's status.
package controller

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/gengwg/rookguard/internal/engine"
	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/kube"
)

var (
	PolicyGVR  = schema.GroupVersionResource{Group: "rookguard.io", Version: "v1alpha1", Resource: "storageupgradepolicies"}
	RequestGVR = schema.GroupVersionResource{Group: "rookguard.io", Version: "v1alpha1", Resource: "storageupgrades"}
)

// Annotations a requester or an admin sets on a StorageUpgrade.
const (
	PauseAnnotation        = "rookguard.io/pause"
	ClearBreakerAnnotation = "rookguard.io/clear-breaker"
)

// Policy is a StorageUpgradePolicy's spec.
type Policy struct {
	CephCluster struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name,omitempty"`
	} `json:"cephCluster"`
	Operator struct {
		Namespace string `json:"namespace,omitempty"`
		Name      string `json:"name,omitempty"`
	} `json:"operator,omitempty"`
	ToolboxSelector   string        `json:"toolboxSelector,omitempty"`
	ToolboxName       string        `json:"toolboxName,omitempty"`
	AllowedTargets    []gate.Target `json:"allowedTargets"`
	RequestNamespaces []string      `json:"requestNamespaces,omitempty"`
	Frozen            bool          `json:"frozen,omitempty"`
	RequireWindow     bool          `json:"requireWindow,omitempty"`
	Config            engine.File   `json:"config,omitempty"`
}

// RequestSpec is a StorageUpgrade's spec.
type RequestSpec struct {
	Policy           string `json:"policy"`
	CephImage        string `json:"cephImage,omitempty"`
	RookVersion      string `json:"rookVersion,omitempty"`
	RotateDaemonKeys bool   `json:"rotateDaemonKeys,omitempty"`
	Window           *struct {
		NotBefore *metav1.Time `json:"notBefore,omitempty"`
		NotAfter  *metav1.Time `json:"notAfter,omitempty"`
	} `json:"window,omitempty"`
	RequestedBy string `json:"requestedBy,omitempty"`
}

func (r RequestSpec) target() gate.Target {
	return gate.Target{CephImage: r.CephImage, RookVersion: r.RookVersion, RotateDaemonKeys: r.RotateDaemonKeys}
}

// Controller holds the clients and settings.
type Controller struct {
	Dyn                 dynamic.Interface
	Kubeconfig, Context string
	Namespace           string // requests namespace; empty watches all
	Log                 *slog.Logger
	Now                 func() time.Time
	// NewEngine builds the engine for one cluster; tests replace it.
	NewEngine func(ref ClusterRef, cfg engine.Config, log *slog.Logger) (*engine.Engine, error)
	// Leading is cancelled when leadership ends: no new step starts after it.
	Leading context.Context
}

func (c *Controller) stopping() bool { return c.Leading != nil && c.Leading.Err() != nil }

// ClusterRef is the cluster a run works on, kept in its status so the run
// finishes on the same cluster whatever happens to its policy.
type ClusterRef struct {
	Namespace         string `json:"namespace"`
	Name              string `json:"name,omitempty"`
	OperatorNamespace string `json:"operatorNamespace,omitempty"`
	OperatorName      string `json:"operatorName,omitempty"`
	ToolboxSelector   string `json:"toolboxSelector,omitempty"`
	ToolboxName       string `json:"toolboxName,omitempty"`
}

func refOf(p Policy) ClusterRef {
	return ClusterRef{
		Namespace: p.CephCluster.Namespace, Name: p.CephCluster.Name,
		OperatorNamespace: p.Operator.Namespace, OperatorName: p.Operator.Name,
		ToolboxSelector: p.ToolboxSelector, ToolboxName: p.ToolboxName,
	}
}

// Status is what the controller keeps in a StorageUpgrade's status: the
// engine's state, plus the cluster and the policy configuration the run
// started with.
type Status struct {
	engine.State
	ObservedGeneration int64        `json:"observedGeneration,omitempty"`
	Cluster            *ClusterRef  `json:"cluster,omitempty"`
	PolicyConfig       *engine.File `json:"policyConfig,omitempty"`
}

func (c *Controller) engineFor(ref ClusterRef, cfg engine.Config, log *slog.Logger) (*engine.Engine, error) {
	if c.NewEngine != nil {
		return c.NewEngine(ref, cfg, log)
	}
	k, err := kube.New(c.Kubeconfig, c.Context, kube.Target{
		Namespace: ref.Namespace, Cluster: ref.Name,
		OperatorNamespace: ref.OperatorNamespace, OperatorName: ref.OperatorName,
		ToolboxSelector: ref.ToolboxSelector, ToolboxName: ref.ToolboxName,
	})
	if err != nil {
		return nil, err
	}
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	return &engine.Engine{K: k, H: helmx.Helm{Kubeconfig: c.Kubeconfig, Context: c.Context, Log: quiet}, Cfg: cfg, Log: log, Now: c.Now}, nil
}

func (c *Controller) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now().UTC()
}

// Main is `rookguard controller`.
func Main(ctx context.Context, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("controller", flag.ExitOnError)
	kubeconfig := fs.String("kubeconfig", "", "kubeconfig path (default: in-cluster or usual loading rules)")
	kctx := fs.String("context", "", "kubeconfig context")
	ns := fs.String("namespace", "", "watch StorageUpgrades in this namespace only (default: all)")
	interval := fs.Duration("interval", 30*time.Second, "time between passes")
	leaseNS := fs.String("lease-namespace", "rookguard-system", "namespace of the leader-election Lease")
	id := fs.String("id", "", "leader-election identity (default: hostname)")
	once := fs.Bool("once", false, "run one pass and exit (for tests)")
	fs.Parse(args)
	k, err := kube.New(*kubeconfig, *kctx, kube.Target{Namespace: "default"})
	if err != nil {
		return err
	}
	c := &Controller{Dyn: k.Dyn, Kubeconfig: *kubeconfig, Context: *kctx, Namespace: *ns, Log: log}
	if *once {
		return c.Pass(ctx)
	}
	if *id == "" {
		*id, _ = os.Hostname()
	}
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: "rookguard-controller", Namespace: *leaseNS},
		Client:     k.Kube.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: *id},
	}
	// A step in flight, and the status that records it, always finish, and
	// the lease is kept until they have: a released lease lets the next
	// controller replay the same step while this one is still in it. On
	// shutdown no new step starts; the lease is released once the pass in
	// flight returns, and Main waits for it before the process exits.
	leCtx, release := context.WithCancel(context.WithoutCancel(ctx))
	defer release()
	var started atomic.Bool
	finished := make(chan struct{})
	context.AfterFunc(ctx, func() {
		if !started.Load() {
			release()
		}
	})
	leaderelection.RunOrDie(leCtx, leaderelection.LeaderElectionConfig{
		Lock: lock, ReleaseOnCancel: true,
		LeaseDuration: 60 * time.Second, RenewDeadline: 40 * time.Second, RetryPeriod: 10 * time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leading context.Context) {
				started.Store(true)
				defer close(finished)
				defer release()
				active, stop := context.WithCancel(leading)
				defer stop()
				defer context.AfterFunc(ctx, stop)()
				log.Info("leading; running passes", "interval", *interval)
				c.Leading = active
				for active.Err() == nil {
					if err := c.Pass(context.WithoutCancel(active)); err != nil {
						log.Error("pass failed", "err", err)
					}
					select {
					case <-active.Done():
					case <-time.After(*interval):
					}
				}
			},
			OnStoppedLeading: func() { log.Info("stopped leading") },
		},
	})
	if started.Load() {
		<-finished
	}
	return nil
}

type request struct {
	u      *unstructured.Unstructured
	spec   RequestSpec
	status Status
}

// Pass handles every open request once.
func (c *Controller) Pass(ctx context.Context) error {
	pl, err := c.Dyn.Resource(PolicyGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list policies: %w", err)
	}
	policies := map[string]Policy{}
	for _, u := range pl.Items {
		var p Policy
		if err := convert(u.Object["spec"], &p); err != nil {
			c.Log.Error("bad policy", "policy", u.GetName(), "err", err)
			continue
		}
		policies[u.GetName()] = p
	}
	rl, err := c.Dyn.Resource(RequestGVR).Namespace(c.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list requests: %w", err)
	}
	var reqs []*request
	for i := range rl.Items {
		u := &rl.Items[i]
		r := &request{u: u}
		if err := convert(u.Object["spec"], &r.spec); err != nil {
			c.Log.Error("bad request", "request", u.GetName(), "err", err)
			continue
		}
		_ = convert(u.Object["status"], &r.status)
		reqs = append(reqs, r)
	}
	sort.Slice(reqs, func(i, j int) bool {
		return reqs[i].u.GetCreationTimestamp().Time.Before(reqs[j].u.GetCreationTimestamp().Time)
	})

	// One started run per Ceph cluster: an early answer for the common case.
	// The lock on the CephCluster and the operator is the real guard.
	active := map[string]string{}
	for _, r := range reqs {
		if r.status.Plan != nil && !r.status.Terminal() && r.status.Cluster != nil {
			active[r.status.Cluster.Namespace] = key(r.u)
		}
	}
	for _, r := range reqs {
		if c.stopping() {
			return nil
		}
		if r.status.Terminal() {
			continue
		}
		c.handle(ctx, r, policies, active)
	}
	return nil
}

func key(u *unstructured.Unstructured) string { return u.GetNamespace() + "/" + u.GetName() }

// handle advances one request, writing its status after every step: no
// step that changes the cluster runs before the state recording the steps
// before it is saved.
func (c *Controller) handle(ctx context.Context, r *request, policies map[string]Policy, active map[string]string) {
	log := c.Log.With("request", key(r.u))
	started := r.status.Plan != nil
	pol, havePolicy := policies[r.spec.Policy]

	var ref ClusterRef
	var file engine.File
	switch {
	case started:
		// A started run stays on its cluster, with its policy's live config
		// if the policy still exists, else the config it started with.
		if r.status.Cluster == nil {
			c.save(ctx, r, func(s *Status) {
				s.Phase, s.Message = engine.PhasePaused, "status lost its cluster reference; an admin must look"
			})
			return
		}
		ref = *r.status.Cluster
		file = pol.Config
		if !havePolicy || refOf(pol) != ref {
			if r.status.PolicyConfig != nil {
				file = *r.status.PolicyConfig
			}
		}
	case !havePolicy:
		c.reject(ctx, r, "PolicyNotFound", fmt.Sprintf("no StorageUpgradePolicy %q", r.spec.Policy))
		return
	default:
		if len(pol.RequestNamespaces) > 0 && !contains(pol.RequestNamespaces, r.u.GetNamespace()) {
			c.reject(ctx, r, "NamespaceNotAllowed", fmt.Sprintf("policy %s does not take requests from namespace %s", r.spec.Policy, r.u.GetNamespace()))
			return
		}
		if !allowed(pol.AllowedTargets, r.spec.target()) {
			c.reject(ctx, r, "TargetNotAllowed", "the requested Rook version, Ceph image and rotation are not one of the policy's allowedTargets")
			return
		}
		now := c.now()
		w := r.spec.Window
		switch {
		case pol.RequireWindow && (w == nil || w.NotBefore == nil || w.NotAfter == nil):
			c.reject(ctx, r, "WindowRequired", "this policy requires spec.window.notBefore and notAfter")
			return
		case w != nil && w.NotAfter != nil && now.After(w.NotAfter.Time):
			c.reject(ctx, r, "WindowMissed", "spec.window.notAfter has passed before the upgrade could start")
			return
		case w != nil && w.NotBefore != nil && now.Before(w.NotBefore.Time):
			c.pending(ctx, r, "OutsideWindow", "waiting for spec.window.notBefore")
			return
		case pol.Frozen:
			c.pending(ctx, r, "Frozen", "the policy is frozen")
			return
		}
		ref, file = refOf(pol), pol.Config
		if other, busy := active[ref.Namespace]; busy && other != key(r.u) {
			c.pending(ctx, r, "Busy", "another upgrade is running on this cluster: "+other)
			return
		}
	}

	cfg, err := file.Config()
	if err != nil {
		if started {
			log.Error("policy config invalid; keeping the stored one", "err", err)
			if r.status.PolicyConfig == nil {
				return
			}
			if cfg, err = r.status.PolicyConfig.Config(); err != nil {
				return
			}
		} else {
			c.reject(ctx, r, "PolicyInvalid", err.Error())
			return
		}
	}
	if cfg.Smoke.Namespace == "" {
		cfg.Smoke.Namespace = r.u.GetNamespace()
	}
	e, err := c.engineFor(ref, cfg, log)
	if err != nil {
		log.Error("client", "err", err)
		return
	}
	ann := r.u.GetAnnotations()
	_, pause := ann[PauseAnnotation]
	_, clear := ann[ClearBreakerAnnotation]
	ctl := engine.Control{Pause: pause, ClearBreaker: clear}
	if r.status.RunID == "" {
		r.status.RunID = string(r.u.GetUID())
	}

	// Quick steps run back to back; each is saved before the next starts.
	for i := 0; i < 5 && !r.status.Terminal(); i++ {
		before, _ := json.Marshal(r.status)
		wasStarted := r.status.Plan != nil
		step := r.status.Step
		stepErr := e.Step(ctx, r.spec.target(), &r.status.State, ctl)
		if !wasStarted && r.status.Plan != nil {
			r.status.Cluster = &ref
			snap := file
			r.status.PolicyConfig = &snap
			active[ref.Namespace] = key(r.u)
		}
		after, _ := json.Marshal(r.status)
		if string(before) != string(after) {
			if err := c.writeStatus(ctx, r); err != nil {
				// Stop: the next step must not run on state that is not saved.
				log.Error("write status; stopping this request's pass", "err", err)
				return
			}
		}
		if stepErr != nil {
			log.Warn("step error; retrying next pass", "step", step, "err", stepErr)
			return
		}
		if clear && r.status.PausedBy != "breaker" {
			// Only once the status records the cleared breaker is the instruction removed.
			c.removeAnnotation(ctx, r, ClearBreakerAnnotation)
			clear, ctl.ClearBreaker = false, false
		}
		if r.status.Step == step || r.status.Step == engine.StepWatch || r.status.Plan == nil || r.status.Phase == engine.PhasePaused || c.stopping() {
			return
		}
	}
}

func (c *Controller) removeAnnotation(ctx context.Context, r *request, name string) {
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, name)
	if _, err := c.Dyn.Resource(RequestGVR).Namespace(r.u.GetNamespace()).Patch(ctx, r.u.GetName(), types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		c.Log.Warn("remove annotation", "request", key(r.u), "annotation", name, "err", err)
	}
}

func (c *Controller) save(ctx context.Context, r *request, change func(*Status)) {
	before, _ := json.Marshal(r.status)
	change(&r.status)
	if after, _ := json.Marshal(r.status); string(before) != string(after) {
		if err := c.writeStatus(ctx, r); err != nil {
			c.Log.Error("write status", "request", key(r.u), "err", err)
		}
	}
}

func (c *Controller) reject(ctx context.Context, r *request, reason, msg string) {
	c.save(ctx, r, func(s *Status) {
		now := c.now()
		if s.FinishedAt != nil {
			now = *s.FinishedAt
		}
		s.Phase, s.Reason, s.Message, s.FinishedAt = engine.PhaseRejected, reason, msg, &now
	})
}

func (c *Controller) pending(ctx context.Context, r *request, reason, msg string) {
	c.save(ctx, r, func(s *Status) { s.Phase, s.Reason, s.Message = engine.PhasePending, reason, msg })
}

// writeStatus saves the status on its own context: a step that has acted
// must be recorded even if the caller is being cancelled.
func (c *Controller) writeStatus(parent context.Context, r *request) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 30*time.Second)
	defer cancel()
	r.status.ObservedGeneration = r.u.GetGeneration()
	var status map[string]any
	if err := convert(r.status, &status); err != nil {
		return err
	}
	res := c.Dyn.Resource(RequestGVR).Namespace(r.u.GetNamespace())
	obj := r.u
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		obj.Object["status"] = status
		var out *unstructured.Unstructured
		if out, err = res.UpdateStatus(ctx, obj, metav1.UpdateOptions{FieldManager: "rookguard"}); err == nil {
			r.u = out
			return nil
		}
		if !apierrors.IsConflict(err) {
			return err
		}
		// Someone changed metadata (an annotation); the status is ours, so
		// write it onto the latest object.
		if obj, err = res.Get(ctx, r.u.GetName(), metav1.GetOptions{}); err != nil {
			return err
		}
	}
	return err
}

func allowed(list []gate.Target, t gate.Target) bool {
	for _, a := range list {
		if a.CephImage == t.CephImage && a.RookVersion == t.RookVersion && a.RotateDaemonKeys == t.RotateDaemonKeys {
			return true
		}
	}
	return false
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func convert(in, out any) error {
	if in == nil {
		return nil
	}
	data, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}
