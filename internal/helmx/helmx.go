// Package helmx upgrades and rolls back the Rook Helm releases through the
// Helm v4 SDK, so rookguard needs no helm binary.
package helmx

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"time"

	"helm.sh/helm/v4/pkg/action"
	"helm.sh/helm/v4/pkg/chart/v2/loader"
	"helm.sh/helm/v4/pkg/cli"
	"helm.sh/helm/v4/pkg/kube"
	"helm.sh/helm/v4/pkg/postrenderer"
	rel "helm.sh/helm/v4/pkg/release/v1"
)

func init() {
	// Apply as the Helm CLI does. Under server-side apply every field the
	// CLI wrote is owned by "helm"; a different manager name conflicts on
	// all of them.
	kube.ManagedFieldsManager = "helm"
}

// Helm talks to one cluster.
type Helm struct {
	Kubeconfig, Context string
	Log                 *slog.Logger
}

// Release names a Helm release and where its chart comes from.
type Release struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	// Repo is the chart repository URL (default https://charts.rook.io/release);
	// Chart is the chart name in it, or a local path or OCI reference.
	Repo  string `json:"repo,omitempty"`
	Chart string `json:"chart"`
	// ServerSideApply is "true", "false" or "auto" (Helm's default).
	// Rook's cluster chart needs "false" on Rook 1.20 under Helm 4.
	ServerSideApply string `json:"serverSideApply,omitempty"`
	// PostRenderer is a command that reads rendered manifests on stdin and
	// writes the manifests to apply on stdout.
	PostRenderer []string `json:"postRenderer,omitempty"`
	// Values are chart values set on every upgrade of this release, over the
	// deployed values and under rookguard's own (images, scaleDownOperator).
	// For a change that has to land with the upgrade, such as more memory for
	// the operator during a key rotation.
	Values map[string]any `json:"values,omitempty"`
}

func (h Helm) config(ns string) (*action.Configuration, *cli.EnvSettings, error) {
	settings := cli.New()
	if h.Kubeconfig != "" {
		settings.KubeConfig = h.Kubeconfig
	}
	if h.Context != "" {
		settings.KubeContext = h.Context
	}
	settings.SetNamespace(ns)
	cfg := action.NewConfiguration()
	if h.Log != nil {
		cfg.SetLogger(h.Log.Handler())
	}
	if err := cfg.Init(settings.RESTClientGetter(), ns, os.Getenv("HELM_DRIVER")); err != nil {
		return nil, nil, fmt.Errorf("helm init for %s: %w", ns, err)
	}
	return cfg, settings, nil
}

// Info is a release's current state.
type Info struct {
	Revision     int
	ChartVersion string
	Status       string
	Values       map[string]any
	// ApplyMethod is "ssa" or "csa", as Helm recorded for the revision.
	ApplyMethod string
	// LatestStatus is the status of the newest revision in any state
	// (pending-upgrade, failed, ...), which may be newer than Revision.
	LatestStatus string
}

// Current returns the deployed revision and its user-supplied values. A
// failed or pending later revision is skipped: the deployed one is what is
// live and what a rollback must return to.
func (h Helm) Current(r Release) (Info, error) {
	cfg, _, err := h.config(r.Namespace)
	if err != nil {
		return Info{}, err
	}
	hist, err := action.NewHistory(cfg).Run(r.Name)
	if err != nil {
		return Info{}, fmt.Errorf("history of %s/%s: %w", r.Namespace, r.Name, err)
	}
	var last, newest *rel.Release
	for _, x := range hist {
		rr, ok := x.(*rel.Release)
		if !ok || rr.Info == nil {
			continue
		}
		if newest == nil || rr.Version > newest.Version {
			newest = rr
		}
		if rr.Info.Status != "deployed" {
			continue
		}
		if last == nil || rr.Version > last.Version {
			last = rr
		}
	}
	if last == nil {
		return Info{}, fmt.Errorf("release %s/%s has no deployed revision", r.Namespace, r.Name)
	}
	info := Info{Revision: last.Version, Values: last.Config, ApplyMethod: last.ApplyMethod, LatestStatus: string(newest.Info.Status)}
	if last.Info != nil {
		info.Status = string(last.Info.Status)
	}
	if last.Chart != nil && last.Chart.Metadata != nil {
		info.ChartVersion = last.Chart.Metadata.Version
	}
	if info.Values == nil {
		info.Values = map[string]any{}
	}
	return info, nil
}

// Latest returns the highest revision of r in any status. A failed upgrade
// still leaves a revision, and may have applied part of its manifests.
func (h Helm) Latest(r Release) (int, error) {
	cfg, _, err := h.config(r.Namespace)
	if err != nil {
		return 0, err
	}
	hist, err := action.NewHistory(cfg).Run(r.Name)
	if err != nil {
		return 0, fmt.Errorf("history of %s/%s: %w", r.Namespace, r.Name, err)
	}
	latest := 0
	for _, x := range hist {
		if rr, ok := x.(*rel.Release); ok && rr.Version > latest {
			latest = rr.Version
		}
	}
	return latest, nil
}

// Upgrade upgrades r to chartVersion, keeping the release's user-supplied
// values and merging set over them (the same as --reuse-values --set). It
// does not wait for resources; callers check the state they need.
func (h Helm) Upgrade(ctx context.Context, r Release, chartVersion string, set map[string]any) (int, error) {
	cur, err := h.Current(r)
	if err != nil {
		return 0, err
	}
	cfg, settings, err := h.config(r.Namespace)
	if err != nil {
		return 0, err
	}
	up := action.NewUpgrade(cfg)
	up.Namespace = r.Namespace
	up.Version = chartVersion
	up.RepoURL = r.Repo
	if up.RepoURL == "" && !isPathOrOCI(r.Chart) {
		up.RepoURL = "https://charts.rook.io/release"
	}
	up.WaitStrategy = kube.HookOnlyStrategy
	up.Timeout = 10 * time.Minute
	// rookguard acts for the release owner, like `helm upgrade --force-conflicts`:
	// its own pause patch, or an interrupted earlier run, can hold fields.
	// Helm accepts the flag only with server-side apply.
	up.ForceConflicts = usesSSA(r.ServerSideApply, cur.ApplyMethod)
	if r.ServerSideApply != "" {
		up.ServerSideApply = r.ServerSideApply
	}
	if len(r.PostRenderer) > 0 {
		up.PostRenderer = execRenderer(r.PostRenderer)
	}
	path, err := up.LocateChart(r.Chart, settings)
	if err != nil {
		return 0, fmt.Errorf("locate chart %s %s: %w", r.Chart, chartVersion, err)
	}
	ch, err := loader.Load(path)
	if err != nil {
		return 0, fmt.Errorf("load chart %s: %w", path, err)
	}
	vals := upgradeValues(cur.Values, r, set)
	res, err := up.RunWithContext(ctx, r.Name, ch, vals)
	if err != nil {
		return 0, fmt.Errorf("upgrade %s/%s to %s: %w", r.Namespace, r.Name, chartVersion, err)
	}
	if rr, ok := res.(*rel.Release); ok {
		return rr.Version, nil
	}
	return 0, nil
}

// Rollback returns r to revision.
func (h Helm) Rollback(r Release, revision int) error {
	cur, err := h.Current(r)
	if err != nil {
		return err
	}
	cfg, _, err := h.config(r.Namespace)
	if err != nil {
		return err
	}
	rb := action.NewRollback(cfg)
	rb.Version = revision
	rb.WaitStrategy = kube.HookOnlyStrategy
	rb.Timeout = 10 * time.Minute
	rb.ForceConflicts = usesSSA(r.ServerSideApply, cur.ApplyMethod)
	if r.ServerSideApply != "" {
		rb.ServerSideApply = r.ServerSideApply
	}
	if err := rb.Run(r.Name); err != nil {
		return fmt.Errorf("rollback %s/%s to %d: %w", r.Namespace, r.Name, revision, err)
	}
	return nil
}

// usesSSA resolves Helm's server-side setting the way Helm does: "auto"
// (or unset) follows the previous revision's apply method.
func usesSSA(setting, previous string) bool {
	switch setting {
	case "true":
		return true
	case "false":
		return false
	}
	return previous == "ssa"
}

func isPathOrOCI(chart string) bool {
	if len(chart) > 6 && chart[:6] == "oci://" {
		return true
	}
	_, err := os.Stat(chart)
	return err == nil
}

// upgradeValues layers an upgrade's values: the deployed ones, then the
// release's configured values, then rookguard's own, which win.
func upgradeValues(deployed map[string]any, r Release, set map[string]any) map[string]any {
	return Merge(Merge(deployed, r.Values), set)
}

// Merge deep-merges b over a, returning a new map. Maps merge; any other
// value in b replaces a's.
func Merge(a, b map[string]any) map[string]any {
	out := make(map[string]any, len(a))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		if bm, ok := v.(map[string]any); ok {
			if am, ok := out[k].(map[string]any); ok {
				out[k] = Merge(am, bm)
				continue
			}
		}
		out[k] = v
	}
	return out
}

type execRenderer []string

func (e execRenderer) Run(in *bytes.Buffer) (*bytes.Buffer, error) {
	cmd := exec.Command(e[0], e[1:]...)
	cmd.Stdin = in
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("post-renderer %s: %w: %s", e[0], err, stderr.String())
	}
	return &out, nil
}

var _ postrenderer.PostRenderer = execRenderer(nil)
