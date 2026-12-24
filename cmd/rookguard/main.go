// Command rookguard upgrades Rook and Ceph, and rotates cephx daemon keys,
// behind safety gates. See README.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gengwg/rookguard/internal/controller"
	"github.com/gengwg/rookguard/internal/engine"
	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/kube"
	"github.com/gengwg/rookguard/internal/version"
)

const usage = `rookguard: gated Rook and Ceph upgrades and cephx key rotation

Usage:
  rookguard check      [flags]   run the preflight gates (read-only)
  rookguard plan       [flags]   show what an upgrade would change (read-only)
  rookguard apply      [flags]   run an upgrade, watch it, verify it
  rookguard pause      [flags]   hold the Rook operator at 0 (stops new daemon restarts)
  rookguard resume     [flags]   release a pause; --clear-breaker releases a breaker pause
  rookguard status     [flags]   show health and rotation progress (read-only)
  rookguard unlock     [flags]   abandon a run: release its lock (a stopped apply resumes without this)
  rookguard controller [flags]   run the in-cluster controller for StorageUpgrade requests

Exit codes for check: 0 all gates pass, 2 a gate says wait, 3 a gate rejects, 1 error.
Run "rookguard <command> -h" for flags.
`

type common struct {
	kubeconfig, context                   string
	ns, cluster, operatorNS, operatorName string
	rookVersion, cephImage, config        string
	rotate, jsonOut, allowGitOps          bool
}

func (c *common) bind(fs *flag.FlagSet, target bool) {
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig path (default: usual loading rules)")
	fs.StringVar(&c.context, "context", "", "kubeconfig context")
	fs.StringVar(&c.ns, "namespace", "rook-ceph", "CephCluster namespace")
	fs.StringVar(&c.cluster, "cluster", "", "CephCluster name (default: the only one in the namespace)")
	fs.StringVar(&c.operatorNS, "operator-namespace", "", "Rook operator namespace (default: --namespace)")
	fs.StringVar(&c.operatorName, "operator-name", "rook-ceph-operator", "Rook operator Deployment name")
	fs.BoolVar(&c.jsonOut, "json", false, "print JSON")
	if target {
		fs.StringVar(&c.rookVersion, "rook-version", "", "target Rook version, e.g. v1.20.10 (default: unchanged)")
		fs.StringVar(&c.cephImage, "ceph-image", "", "target Ceph image, e.g. quay.io/ceph/ceph:v19.2.7 (default: unchanged)")
		fs.BoolVar(&c.rotate, "rotate-daemon-keys", false, "rotate the daemon cephx keys to the next generation")
		fs.StringVar(&c.config, "config", "", "YAML file with gates, releases, smoke test and maxDuration")
		fs.BoolVar(&c.allowGitOps, "allow-gitops-drift", false, "change objects a GitOps controller owns (it may revert them)")
	}
}

func (c *common) client() (*kube.Client, error) {
	return kube.New(c.kubeconfig, c.context, kube.Target{Namespace: c.ns, Cluster: c.cluster, OperatorNamespace: c.operatorNS, OperatorName: c.operatorName})
}

func (c *common) target() gate.Target {
	return gate.Target{CephImage: c.cephImage, RookVersion: c.rookVersion, RotateDaemonKeys: c.rotate}
}

func (c *common) engine(log *slog.Logger) (*engine.Engine, *kube.Client, error) {
	k, err := c.client()
	if err != nil {
		return nil, nil, err
	}
	cfg, err := engine.LoadFile(c.config)
	if err != nil {
		return nil, nil, err
	}
	if c.allowGitOps {
		cfg.Options.AllowGitOpsDrift = true
	}
	return &engine.Engine{K: k, H: helmx.Helm{Kubeconfig: c.kubeconfig, Context: c.context, Log: quiet(log)}, Cfg: cfg, Log: log}, k, nil
}

// quiet keeps Helm's own debug logging out of rookguard's output.
func quiet(*slog.Logger) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(1)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	stopOn := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) { // nohup: keep running without the terminal
		stopOn = append(stopOn, syscall.SIGHUP)
	}
	ctx, stop := signal.NotifyContext(context.Background(), stopOn...)
	defer stop()
	cmd, args := os.Args[1], os.Args[2:]
	var code int
	var err error
	switch cmd {
	case "check":
		code, err = runCheck(ctx, args, log)
	case "plan":
		err = runPlan(ctx, args, log)
	case "apply":
		err = runApply(ctx, args, log)
	case "pause":
		err = runPause(ctx, args, true)
	case "resume":
		err = runPause(ctx, args, false)
	case "status":
		err = runStatus(ctx, args)
	case "unlock":
		err = runUnlock(ctx, args)
	case "controller":
		err = controller.Main(ctx, args, log)
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runCheck(ctx context.Context, args []string, log *slog.Logger) (int, error) {
	var c common
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	c.bind(fs, true)
	fs.Parse(args)
	e, _, err := c.engine(log)
	if err != nil {
		return 1, err
	}
	_, findings, plan, err := e.Check(ctx, c.target())
	if err != nil {
		return 1, err
	}
	if c.jsonOut {
		printJSON(map[string]any{"allowed": gate.Allowed(findings), "findings": findings, "plan": plan})
	} else {
		for _, f := range findings {
			fmt.Printf("%-7s %-24s %s\n", f.Verdict, f.Gate, f.Message)
		}
	}
	switch w := gate.Worst(findings); {
	case w == nil:
		return 0, nil
	case w.Verdict == gate.Wait:
		return 2, nil
	default:
		return 3, nil
	}
}

func runPlan(ctx context.Context, args []string, log *slog.Logger) error {
	var c common
	fs := flag.NewFlagSet("plan", flag.ExitOnError)
	c.bind(fs, true)
	fs.Parse(args)
	e, _, err := c.engine(log)
	if err != nil {
		return err
	}
	s, findings, plan, err := e.Check(ctx, c.target())
	if err != nil {
		return err
	}
	if plan == nil {
		w := gate.Worst(findings)
		if s.Cluster.Owner.GitOps() && w != nil && w.Reason == "GitOpsManaged" {
			e.Cfg.Options.AllowGitOpsDrift = true
			if _, _, p, err := e.Check(ctx, c.target()); err == nil && p != nil {
				fmt.Printf("The CephCluster is managed by %s. Make this change in git instead:\n  %s\n", s.Cluster.Owner.Kind, p.GitOpsChange())
				return nil
			}
		}
		return fmt.Errorf("rejected: %s: %s", w.Reason, w.Message)
	}
	if c.jsonOut {
		printJSON(plan)
		return nil
	}
	fmt.Print(plan.Describe())
	if !gate.Allowed(findings) {
		w := gate.Worst(findings)
		fmt.Printf("\nNot ready to start now: %s: %s\n", w.Reason, w.Message)
	}
	return nil
}

func runApply(ctx context.Context, args []string, log *slog.Logger) error {
	var c common
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	c.bind(fs, true)
	yes := fs.Bool("yes", false, "start without asking (required)")
	stateFile := fs.String("state-file", "rookguard-state.json", "where progress is kept, so a stopped run can resume")
	interval := fs.Duration("interval", 20*time.Second, "time between watch samples")
	wait := fs.Bool("wait-gates", false, "wait for gates that say wait, instead of exiting")
	fs.Parse(args)
	e, k, err := c.engine(log)
	if err != nil {
		return err
	}
	var st engine.State
	if data, err := os.ReadFile(*stateFile); err == nil {
		if err := json.Unmarshal(data, &st); err != nil {
			return fmt.Errorf("%s: %w", *stateFile, err)
		}
		if st.Terminal() {
			return fmt.Errorf("%s holds a finished run (%s); remove it to start another", *stateFile, st.Phase)
		}
		if st.Plan != nil {
			stored, want := st.Plan.Target, c.target()
			if want.RookVersion != "" {
				if v, err := version.Parse(want.RookVersion); err == nil {
					want.RookVersion = "v" + v.String()
				}
			}
			if stored.CephImage != want.CephImage || stored.RookVersion != want.RookVersion || stored.RotateDaemonKeys != want.RotateDaemonKeys {
				return fmt.Errorf("%s holds a run for Rook %q, Ceph %q, rotate %v; the flags ask for Rook %q, Ceph %q, rotate %v",
					*stateFile, stored.RookVersion, stored.CephImage, stored.RotateDaemonKeys, want.RookVersion, want.CephImage, want.RotateDaemonKeys)
			}
		}
		log.Info("resuming run from state file", "step", st.Step, "phase", st.Phase)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if st.RunID == "" {
		host, _ := os.Hostname()
		st.RunID = fmt.Sprintf("cli-%s-%d", host, time.Now().Unix())
	}
	e.Cfg.Options.RunID = st.RunID
	if st.Plan == nil {
		_, findings, plan, err := e.Check(ctx, c.target())
		if err != nil {
			return err
		}
		if plan != nil {
			fmt.Print(plan.Describe(), "\n")
		}
		if w := gate.Worst(findings); w != nil && (w.Verdict == gate.Reject || !*wait) {
			for _, f := range findings {
				if f.Verdict != gate.Pass {
					fmt.Printf("%-7s %-24s %s\n", f.Verdict, f.Gate, f.Message)
				}
			}
			return fmt.Errorf("not starting: %s", w.Reason)
		}
		if !*yes {
			return errors.New("re-run with --yes to start")
		}
	}
	// The state is written before anything acts on it, atomically, and a
	// failed write stops the run: a lost state would lose the rollback baseline.
	save := func() error {
		data, err := json.MarshalIndent(st, "", "  ")
		if err != nil {
			return err
		}
		tmp := *stateFile + ".tmp"
		if err := os.WriteFile(tmp, data, 0o600); err != nil {
			return err
		}
		return os.Rename(tmp, *stateFile)
	}
	last := ""
	for !st.Terminal() {
		// The pause on the operator is read by the engine itself.
		_, clearBreaker, err := k.OperatorControl(ctx)
		if err != nil {
			log.Warn("read control annotations", "err", err)
		}
		if err := e.Step(ctx, c.target(), &st, engine.Control{ClearBreaker: clearBreaker}); err != nil && ctx.Err() == nil {
			log.Warn("step error; retrying", "step", st.Step, "err", err)
		}
		if err := save(); err != nil {
			return fmt.Errorf("save %s (the cluster may have changed; do not delete the lock until you have looked): %w", *stateFile, err)
		}
		if clearBreaker && st.PausedBy != "breaker" {
			_ = k.SetOperatorAnnotation(context.Background(), kube.ClearBreakerAnnotation, nil)
		}
		if line := fmt.Sprintf("[%s] %s %s: %s", time.Now().Format("15:04:05"), st.Phase, st.Step, st.Message); line != last {
			fmt.Println(line)
			last = line
		}
		if st.Terminal() {
			break
		}
		if st.Phase == engine.PhasePending && st.Plan == nil && !*wait {
			return fmt.Errorf("not starting: %s: %s", st.Reason, st.Message)
		}
		select {
		case <-ctx.Done():
			fmt.Printf("stopped; progress is in %s and `rookguard apply` with the same flags resumes it\n", *stateFile)
			return nil
		case <-time.After(*interval):
		}
	}
	if st.Phase != engine.PhaseSucceeded {
		return fmt.Errorf("%s: %s: %s", st.Phase, st.Reason, st.Message)
	}
	return nil
}

func runPause(ctx context.Context, args []string, pause bool) error {
	var c common
	name := "resume"
	if pause {
		name = "pause"
	}
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	c.bind(fs, false)
	who := fs.String("by", os.Getenv("USER"), "who is pausing, recorded on the operator")
	clear := fs.Bool("clear-breaker", false, "resume: also release a pause the breaker set")
	fs.Parse(args)
	k, err := c.client()
	if err != nil {
		return err
	}
	if pause {
		if err := k.SetOperatorAnnotation(ctx, kube.PauseAnnotation, kube.Stamp(*who)); err != nil {
			return err
		}
		if err := k.Pause(ctx); err != nil {
			return err
		}
		fmt.Println("operator held at 0; Rook starts no further daemon restarts until `rookguard resume`")
		return nil
	}
	if err := k.SetOperatorAnnotation(ctx, kube.PauseAnnotation, nil); err != nil {
		return err
	}
	s, err := k.Snapshot(ctx)
	if err != nil {
		return err
	}
	if s.Cluster.RunLock != "" || s.Operator.RunLock != "" {
		// A run owns the operator's replicas (it may be holding it on purpose
		// before the new operator may start); it restores them itself.
		runs := s.Cluster.RunLock
		switch {
		case runs == "":
			runs = s.Operator.RunLock
		case s.Operator.RunLock != "" && s.Operator.RunLock != runs:
			runs += " (CephCluster) and " + s.Operator.RunLock + " (operator)"
		}
		fmt.Printf("pause request removed; the run holding the lock, %s, restores the operator when it is ready to.\n"+
			"If that run has ended (for example in RollbackIncomplete), nothing will: check its state, then `rookguard unlock` and resume again.\n", runs)
		if *clear {
			if err := k.SetOperatorAnnotation(ctx, kube.ClearBreakerAnnotation, kube.Stamp(*who)); err != nil {
				return err
			}
			fmt.Println("breaker clear requested (honoured by CLI runs; for a controller run annotate its StorageUpgrade)")
		}
		return nil
	}
	if *clear {
		if err := k.SetOperatorAnnotation(ctx, kube.ClearBreakerAnnotation, kube.Stamp(*who)); err != nil {
			return err
		}
		fmt.Println("breaker clear requested; a running apply resumes on its next sample")
		return nil
	}
	if err := k.Resume(ctx); err != nil {
		return err
	}
	fmt.Println("operator replicas restored")
	return nil
}

func runUnlock(ctx context.Context, args []string) error {
	var c common
	fs := flag.NewFlagSet("unlock", flag.ExitOnError)
	c.bind(fs, false)
	run := fs.String("run", "", "release only this run's lock")
	force := fs.Bool("force", false, "release whichever run holds the lock")
	fs.Parse(args)
	if *run == "" && !*force {
		return errors.New("name the run with --run, or use --force once you know no run is in progress")
	}
	k, err := c.client()
	if err != nil {
		return err
	}
	s, err := k.Snapshot(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("lock holders: CephCluster %q, operator %q\n", s.Cluster.RunLock, s.Operator.RunLock)
	if err := k.Unlock(ctx, *run, *force); err != nil {
		return err
	}
	fmt.Println("released")
	return nil
}

func runStatus(ctx context.Context, args []string) error {
	var c common
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	c.bind(fs, false)
	fs.Parse(args)
	k, err := c.client()
	if err != nil {
		return err
	}
	s, err := k.Snapshot(ctx)
	if err != nil {
		return err
	}
	if c.jsonOut {
		printJSON(map[string]any{"snapshot": s, "progress": gate.ProgressOf(s), "problems": gate.Problems(s, gate.Gates{})})
		return nil
	}
	fmt.Printf("CephCluster %s/%s: phase %s, Ceph %s (spec %s)\n", s.Cluster.Namespace, s.Cluster.Name, s.Cluster.Phase, s.Cluster.RunningVersion, s.Cluster.Image)
	fmt.Printf("Operator: %s, %d/%d ready", s.Operator.Image, s.Operator.ReadyReplicas, s.Operator.Replicas)
	if s.Operator.PausedReplicas > 0 {
		fmt.Printf(" (paused by rookguard; %d to restore)", s.Operator.PausedReplicas)
	}
	fmt.Println()
	if s.Cluster.RunLock != "" || s.Operator.RunLock != "" {
		fmt.Printf("Locked by run: CephCluster %q, operator %q\n", s.Cluster.RunLock, s.Operator.RunLock)
	}
	if s.Ceph == nil {
		fmt.Println("Ceph: unreadable:", s.CephErr)
	} else {
		p := gate.ProgressOf(s)
		fmt.Printf("Ceph: %s; %d/%d OSDs up; %d PGs not clean; %d service keys on the old key type\n",
			s.Ceph.Health.Status, s.Ceph.OSDMap.NumUpOSDs, s.Ceph.OSDMap.NumOSDs, p.PGsNotClean, p.ServiceKeysLeft)
	}
	for _, k := range []string{"mon", "mgr", "osd", "admin", "csi"} {
		if x, ok := s.Cluster.Cephx[k]; ok {
			fmt.Printf("  %-6s generation %d %s\n", k, x.KeyGeneration, x.KeyType)
		}
	}
	return nil
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
