package gate

import (
	"fmt"
	"strings"
	"time"

	"github.com/gengwg/rookguard/internal/snapshot"
	"github.com/gengwg/rookguard/internal/version"
)

// Breaker tracks how long the cluster has been past a threshold during the
// rolling restart. A zero Breaker is ready to use.
type Breaker struct {
	// BadSince is when the current run of bad samples started; zero when the
	// last sample was good.
	BadSince time.Time `json:"badSince,omitempty"`
	Reason   string    `json:"reason,omitempty"`
	// FSDegradedSince tracks a degraded CephFS on its own, longer, clock.
	FSDegradedSince time.Time `json:"fsDegradedSince,omitempty"`
}

// Observe records one sample and reports whether the breaker trips: the
// cluster has been past a threshold for at least g.SustainedFor.
func (b *Breaker) Observe(s snapshot.Snapshot, g Gates) (tripped bool, reason string) {
	g = g.WithDefaults()
	if s.Ceph != nil && (s.Ceph.Has("FS_DEGRADED") || s.Ceph.Has("MDS_ALL_DOWN")) {
		if b.FSDegradedSince.IsZero() {
			b.FSDegradedSince = s.Time
		}
		if d := s.Time.Sub(b.FSDegradedSince); d >= g.FSDegradedFor {
			b.Reason = "CephFS degraded"
			return true, fmt.Sprintf("for %s: CephFS degraded (an MDS may be stuck in replay or reconnect; restarting the active MDS pod usually recovers it, and Rook cannot restart MDS daemons meanwhile)", d.Round(time.Second))
		}
	} else {
		b.FSDegradedSince = time.Time{}
	}
	bad := Problems(s, g)
	if len(bad) == 0 {
		b.BadSince, b.Reason = time.Time{}, ""
		return false, ""
	}
	if b.BadSince.IsZero() {
		b.BadSince = s.Time
	}
	b.Reason = strings.Join(bad, "; ")
	if s.Time.Sub(b.BadSince) >= g.SustainedFor {
		return true, fmt.Sprintf("for %s: %s", s.Time.Sub(b.BadSince).Round(time.Second), b.Reason)
	}
	return false, b.Reason
}

// Problems lists the thresholds a mid-run sample is past. Degraded PGs and a
// few OSDs down are expected while daemons restart; these are not.
func Problems(s snapshot.Snapshot, g Gates) []string {
	g = g.WithDefaults()
	if s.Ceph == nil {
		return []string{"ceph status unreadable: " + s.CephErr}
	}
	c := s.Ceph
	var bad []string
	if c.OSDsDown() > *g.MaxOSDsDown {
		bad = append(bad, fmt.Sprintf("%d OSDs down (max %d)", c.OSDsDown(), *g.MaxOSDsDown))
	}
	if p := c.PGsNotActivePercent(); p > *g.MaxPGsNotActivePercent {
		bad = append(bad, fmt.Sprintf("%.2f%% of PGs not active (max %.2f%%)", p, *g.MaxPGsNotActivePercent))
	}
	if c.Has("SLOW_OPS") {
		bad = append(bad, "slow ops")
	}
	if !c.QuorumFull() && len(c.QuorumNames) <= c.MonMap.NumMons/2 {
		bad = append(bad, "monitor quorum lost")
	}
	if s.Operator.Replicas > 0 && s.Operator.ReadyReplicas == 0 {
		bad = append(bad, "Rook operator not ready")
	}
	if extra := subtract(c.CheckNames("HEALTH_ERR"), g.AllowedErrChecks); len(extra) > 0 {
		bad = append(bad, "HEALTH_ERR: "+strings.Join(extra, ", "))
	}
	return bad
}

// StuckOnExpectedErr reports whether Rook has stopped an upgrade because Ceph
// is HEALTH_ERR, and the only ERR checks are the allowed ones. Rook releases
// before v1.20.11 and v1.21.3 (without rook/rook#18759) do this after any
// operator restart once the mons
// run a Ceph with AES256K: the auth checks are ERR until the rotation they
// wait on finishes. It returns the checks to mute.
func StuckOnExpectedErr(s snapshot.Snapshot, g Gates) []string {
	g = g.WithDefaults()
	if s.Ceph == nil || !strings.Contains(s.Cluster.Message, "refusing to upgrade") {
		return nil
	}
	errs := s.Ceph.CheckNames("HEALTH_ERR")
	// Only the two checks the rotation itself raises, whatever else a
	// platform team allows at the start.
	if len(errs) == 0 || len(subtract(errs, rotationErrChecks)) > 0 {
		return nil
	}
	return errs
}

var rotationErrChecks = []string{"AUTH_INSECURE_SERVICE_KEY_TYPE", "AUTH_INSECURE_SERVICE_TICKETS"}

// Progress is what a status shows while the rotation runs.
type Progress struct {
	ServiceKeysLeft int     `json:"serviceKeysLeft"`
	OSDsDown        int     `json:"osdsDown"`
	PGsNotClean     int     `json:"pgsNotClean"`
	PGsNotActivePct float64 `json:"pgsNotActivePercent"`
}

// ProgressOf summarises a sample.
func ProgressOf(s snapshot.Snapshot) Progress {
	if s.Ceph == nil {
		return Progress{}
	}
	return Progress{
		ServiceKeysLeft: s.Ceph.Health.Checks["AUTH_INSECURE_SERVICE_KEY_TYPE"].Summary.Count,
		OSDsDown:        s.Ceph.OSDsDown(),
		PGsNotClean:     s.Ceph.PGsNotClean(),
		PGsNotActivePct: s.Ceph.PGsNotActivePercent(),
	}
}

// Done returns what still stands between the cluster and the target; an
// empty list means the upgrade is complete.
func Done(s snapshot.Snapshot, t Target) []string {
	var pending []string
	if s.Ceph == nil {
		return []string{"ceph status unreadable: " + s.CephErr}
	}
	c := s.Ceph
	// Muted checks count: a mute must never hide an unfinished rotation.
	if errs := c.AllCheckNames("HEALTH_ERR"); len(errs) > 0 {
		pending = append(pending, "HEALTH_ERR: "+strings.Join(errs, ", "))
	}
	if c.OSDsDown() > 0 || c.OSDsOut() > 0 {
		pending = append(pending, fmt.Sprintf("%d OSDs down, %d out", c.OSDsDown(), c.OSDsOut()))
	}
	if n := c.PGsNotClean(); n > 0 {
		pending = append(pending, fmt.Sprintf("%d PGs not active+clean", n))
	}
	if !c.QuorumFull() {
		pending = append(pending, "monitors not all in quorum")
	}
	if s.Cluster.Phase != "Ready" {
		pending = append(pending, fmt.Sprintf("CephCluster phase %q", s.Cluster.Phase))
	}
	if t.CephImage != "" {
		want, _ := version.FromImage(t.CephImage)
		got, err := version.Parse(s.Cluster.RunningVersion)
		if err != nil || got != want {
			pending = append(pending, fmt.Sprintf("Ceph running %q, want %s", s.Cluster.RunningVersion, want))
		}
	}
	if t.RookVersion != "" {
		want, _ := version.Parse(t.RookVersion)
		got, err := version.FromImage(s.Operator.Image)
		if err != nil || got != want {
			pending = append(pending, fmt.Sprintf("Rook operator %q, want %s", s.Operator.Image, want))
		}
		if s.Operator.ReadyReplicas < 1 {
			pending = append(pending, "Rook operator not ready")
		}
	}
	if t.RotateDaemonKeys && t.KeyGeneration > 0 {
		for _, k := range []string{"mon", "mgr", "osd", "admin"} {
			x := s.Cluster.Cephx[k]
			if x.KeyGeneration < t.KeyGeneration {
				pending = append(pending, fmt.Sprintf("%s keys at generation %d, want %d", k, x.KeyGeneration, t.KeyGeneration))
			}
		}
		for _, k := range []string{"mgr", "osd"} {
			if kt := s.Cluster.Cephx[k].KeyType; kt != "aes256k" {
				pending = append(pending, fmt.Sprintf("%s key type %q, want aes256k", k, kt))
			}
		}
		for _, ch := range s.Children {
			if ch.Daemon.KeyGeneration < t.KeyGeneration {
				pending = append(pending, fmt.Sprintf("%s %s daemon keys at generation %d, want %d", ch.Kind, ch.Name, ch.Daemon.KeyGeneration, t.KeyGeneration))
			}
		}
	}
	for _, ch := range s.Children {
		if ch.Phase != "" && ch.Phase != "Ready" {
			pending = append(pending, fmt.Sprintf("%s %s phase %q", ch.Kind, ch.Name, ch.Phase))
		}
	}
	return append(pending, daemonsPending(s.Daemons, t)...)
}

// daemonsPending names the daemons that are not on the target versions or may
// still run pods from before the last update. The
// CephCluster's own status cannot tell: Rook writes the new version there
// before it restarts anything, and skips the OSDs of a cordoned node without
// an error.
func daemonsPending(ds []snapshot.Daemon, t Target) []string {
	if len(ds) == 0 {
		return []string{"no Ceph daemon Deployments found"}
	}
	var pending []string
	check := func(what string, isBehind func(snapshot.Daemon) bool) {
		var behind []string
		for _, d := range ds {
			if isBehind(d) {
				behind = append(behind, d.Name)
			}
		}
		if len(behind) == 0 {
			return
		}
		// The list ends up in the run's status, and a cluster can have thousands.
		names := strings.Join(behind[:min(3, len(behind))], ", ")
		if more := len(behind) - 3; more > 0 {
			names += fmt.Sprintf(" and %d more", more)
		}
		pending = append(pending, fmt.Sprintf("%d of %d daemons %s: %s", len(behind), len(ds), what, names))
	}
	isNot := func(label string, want version.V) bool {
		got, err := version.Parse(label)
		return err != nil || got != want
	}
	if t.CephImage != "" {
		want, _ := version.FromImage(t.CephImage)
		check("not on Ceph "+want.String(), func(d snapshot.Daemon) bool { return isNot(d.CephVersion, want) })
	}
	if t.RookVersion != "" {
		want, _ := version.Parse(t.RookVersion)
		check("not on Rook "+want.String(), func(d snapshot.Daemon) bool { return isNot(d.RookVersion, want) })
	}
	check("may still run old pods", func(d snapshot.Daemon) bool { return d.OldPods })
	return pending
}
