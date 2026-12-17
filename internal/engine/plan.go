package engine

import (
	"fmt"
	"sort"
	"strings"

	"github.com/gengwg/rookguard/internal/gate"
	"github.com/gengwg/rookguard/internal/helmx"
	"github.com/gengwg/rookguard/internal/snapshot"
	"github.com/gengwg/rookguard/internal/version"
)

// Plan is what an upgrade will change, worked out before anything runs.
type Plan struct {
	Target gate.Target `json:"target"`
	// OperatorChange is true when the Rook operator chart moves to Target.RookVersion.
	OperatorChange bool `json:"operatorChange"`
	// ClusterMode is "helm" (upgrade the cluster chart) or "patch" (merge-patch the CephCluster).
	ClusterMode string `json:"clusterMode"`
	// ClusterSpec is the CephCluster spec change.
	ClusterSpec map[string]any `json:"clusterSpec"`
	// ClusterValues is the cluster chart values change (helm mode).
	ClusterValues map[string]any `json:"clusterValues,omitempty"`
	// ClusterChartVersion is the cluster chart version to upgrade to (helm mode).
	ClusterChartVersion string            `json:"clusterChartVersion,omitempty"`
	OperatorRelease     *helmx.Release    `json:"operatorRelease,omitempty"`
	ClusterRelease      *helmx.Release    `json:"clusterRelease,omitempty"`
	Steps               []string          `json:"steps"`
	From                map[string]string `json:"from"`
	// Smoke is true when the config names a storage class to smoke-test.
	Smoke bool `json:"smoke,omitempty"`
}

// Step names, in order. A plan uses a subset.
const (
	StepHoldOperator  = "HoldOperator"
	StepApplyCluster  = "ApplyCluster"
	StepStartOperator = "StartOperator"
	StepWatch         = "Watch"
	StepVerify        = "Verify"
)

// Releases override the Helm releases rookguard finds from Helm's own
// annotations on the operator Deployment and the CephCluster.
type Releases struct {
	Operator *helmx.Release `json:"operator,omitempty"`
	Cluster  *helmx.Release `json:"cluster,omitempty"`
}

// MakePlan works out the changes for target on the cluster in s.
func MakePlan(s snapshot.Snapshot, t gate.Target, rel Releases, clusterChartVersion string) (Plan, error) {
	p := Plan{Target: t, From: map[string]string{
		"rook": s.Operator.Image, "ceph": s.Cluster.Image,
		"keyGeneration": fmt.Sprint(s.Cluster.SpecKeyGeneration),
	}}
	cur, err := version.FromImage(s.Operator.Image)
	if err != nil {
		return p, err
	}
	if t.RookVersion != "" {
		v, err := version.Parse(t.RookVersion)
		if err != nil {
			return p, err
		}
		// Rook's charts and images are tagged v<major>.<minor>.<patch>.
		p.Target.RookVersion = "v" + v.String()
		p.OperatorChange = v != cur
	}

	spec := map[string]any{}
	if t.CephImage != "" && t.CephImage != s.Cluster.Image {
		spec["cephVersion"] = map[string]any{"image": t.CephImage}
	}
	if t.RotateDaemonKeys {
		gen := s.Cluster.SpecKeyGeneration
		for _, k := range []string{"mon", "mgr", "osd", "admin"} {
			if g := s.Cluster.Cephx[k].KeyGeneration; g > gen {
				gen = g
			}
		}
		for _, ch := range s.Children {
			if ch.Daemon.KeyGeneration > gen {
				gen = ch.Daemon.KeyGeneration
			}
		}
		p.Target.KeyGeneration = gen + 1
		spec["security"] = map[string]any{"cephx": map[string]any{"daemon": map[string]any{
			"keyRotationPolicy": "KeyGeneration", "keyGeneration": p.Target.KeyGeneration,
		}}}
	}
	p.ClusterSpec = spec

	if s.Cluster.Owner.Kind == "Helm" || rel.Cluster != nil {
		p.ClusterMode = "helm"
		r := releaseFor(rel.Cluster, s.Cluster.Owner, "rook-ceph-cluster")
		p.ClusterRelease = &r
		// Pin the images even when unchanged: a newer chart's defaults would
		// otherwise roll out another Ceph than the plan says.
		values := helmx.Merge(spec, map[string]any{})
		image := s.Cluster.Image
		if t.CephImage != "" {
			image = t.CephImage
		}
		values["cephVersion"] = map[string]any{"image": image}
		p.ClusterValues = map[string]any{"cephClusterSpec": values}
		// The chart also renders spec.cephVersion from top-level cephImage
		// (its default is a newer Ceph), as a second key in the same map; pin
		// it to the same image so which key the parser keeps cannot matter.
		if repo, tag, ok := splitImage(image); ok {
			p.ClusterValues["cephImage"] = map[string]any{"repository": repo, "tag": tag}
		}
		// The toolbox is not managed by the operator; keep it on the cluster's Ceph.
		toolbox := s.ToolboxImage
		if t.CephImage != "" {
			toolbox = t.CephImage
		}
		if toolbox != "" {
			p.ClusterValues["toolbox"] = map[string]any{"image": toolbox}
		}
		p.ClusterChartVersion = clusterChartVersion
		if p.OperatorChange {
			p.ClusterChartVersion = p.Target.RookVersion
		}
	} else {
		p.ClusterMode = "patch"
	}
	if p.OperatorChange {
		r := releaseFor(rel.Operator, s.Operator.Owner, "rook-ceph")
		p.OperatorRelease = &r
		p.Steps = []string{StepHoldOperator, StepApplyCluster, StepStartOperator, StepWatch, StepVerify}
	} else {
		p.Steps = []string{StepApplyCluster, StepWatch, StepVerify}
	}
	return p, nil
}

func releaseFor(override *helmx.Release, owner snapshot.Owner, chart string) helmx.Release {
	r := helmx.Release{Name: owner.Release, Namespace: owner.Namespace, Chart: chart}
	if override != nil {
		if override.Name != "" {
			r.Name = override.Name
		}
		if override.Namespace != "" {
			r.Namespace = override.Namespace
		}
		if override.Chart != "" {
			r.Chart = override.Chart
		}
		r.Repo = override.Repo
		r.ServerSideApply = override.ServerSideApply
		r.PostRenderer = override.PostRenderer
		r.Values = override.Values
	}
	if chart == "rook-ceph-cluster" && r.ServerSideApply == "" {
		// Rook 1.20's CephCluster and CephObjectStore schemas reject or fight
		// over fields under Helm 4's server-side apply default.
		r.ServerSideApply = "false"
	}
	return r
}

// Describe renders the plan for a person.
func (p Plan) Describe() string {
	var b strings.Builder
	fmt.Fprintf(&b, "From: Rook %s, Ceph %s, daemon key generation %s\n", p.From["rook"], p.From["ceph"], p.From["keyGeneration"])
	fmt.Fprintf(&b, "To:   Rook %s, Ceph %s", or(p.Target.RookVersion, "(unchanged)"), or(p.Target.CephImage, "(unchanged)"))
	if p.Target.RotateDaemonKeys {
		fmt.Fprintf(&b, ", daemon keys rotated to generation %d", p.Target.KeyGeneration)
	}
	b.WriteString("\n\nSteps:\n")
	n := 1
	for _, s := range p.Steps {
		switch s {
		case StepHoldOperator:
			fmt.Fprintf(&b, "%d. Hold the operator at 0 and upgrade its chart %s/%s to %s (CRDs and RBAC first; nothing reconciles)%s.\n", n, p.OperatorRelease.Namespace, p.OperatorRelease.Name, p.Target.RookVersion, postRendered(p.OperatorRelease)+releaseValues(p.OperatorRelease))
		case StepApplyCluster:
			if p.ClusterMode == "helm" {
				fmt.Fprintf(&b, "%d. Upgrade the cluster chart %s/%s (chart %s)%s with: %s\n", n, p.ClusterRelease.Namespace, p.ClusterRelease.Name, or(p.ClusterChartVersion, "unchanged"), postRendered(p.ClusterRelease)+releaseValues(p.ClusterRelease), compact(p.ClusterValues))
			} else {
				fmt.Fprintf(&b, "%d. Patch the CephCluster spec: %s\n", n, compact(p.ClusterSpec))
			}
		case StepStartOperator:
			fmt.Fprintf(&b, "%d. Start the operator on %s%s; it upgrades and rotates in one restart pass. No rollback after this step.\n", n, p.Target.RookVersion, postRendered(p.OperatorRelease)+releaseValues(p.OperatorRelease))
		case StepWatch:
			fmt.Fprintf(&b, "%d. Watch the rolling restart; pause the operator if the breaker trips.\n", n)
		case StepVerify:
			smoke := "volume smoke test"
			if !p.Smoke {
				smoke = "no smoke test (none configured)"
			}
			fmt.Fprintf(&b, "%d. Verify: no HEALTH_ERR, all PGs active+clean, versions and key generations reached, %s.\n", n, smoke)
		}
		n++
	}
	return b.String()
}

func postRendered(r *helmx.Release) string {
	if r == nil || len(r.PostRenderer) == 0 {
		return ""
	}
	return ", through the post-renderer " + strings.Join(r.PostRenderer, " ")
}

func releaseValues(r *helmx.Release) string {
	if r == nil || len(r.Values) == 0 {
		return ""
	}
	return ", with " + compact(r.Values)
}

// splitImage splits an image reference at its last colon after the last
// slash, so the chart's "repository:tag" renders it back unchanged, a digest
// ("repo@sha256:hex") included.
func splitImage(image string) (repo, tag string, ok bool) {
	i := strings.LastIndex(image, ":")
	if i <= strings.LastIndex(image, "/") {
		return "", "", false
	}
	return image[:i], image[i+1:], true
}

// GitOpsChange renders the change to make in git when a GitOps controller owns the cluster.
func (p Plan) GitOpsChange() string {
	return "cephClusterSpec: " + compact(p.ClusterSpec)
}

func or(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func compact(m map[string]any) string {
	var parts []string
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		if mm, ok := v.(map[string]any); ok {
			for k, vv := range mm {
				walk(strings.TrimPrefix(prefix+"."+k, "."), vv)
			}
			return
		}
		parts = append(parts, fmt.Sprintf("%s=%v", prefix, v))
	}
	walk("", m)
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

// OperatorValues are the values every operator chart upgrade sets. The image
// tag is set explicitly: a release whose values pin image.tag (common with
// mirrored registries) would otherwise render the old operator.
func (p Plan) OperatorValues(scaleDown bool) map[string]any {
	return map[string]any{"scaleDownOperator": scaleDown, "image": map[string]any{"tag": p.Target.RookVersion}}
}

// RefreshReleases re-applies the configured release overrides (repo, chart,
// apply method, post-renderer) to a stored plan, so a run follows the current
// configuration rather than whatever was stored with it.
func (p *Plan) RefreshReleases(rel Releases) {
	refresh := func(cur *helmx.Release, override *helmx.Release, chart string) *helmx.Release {
		r := releaseFor(override, snapshot.Owner{Release: cur.Name, Namespace: cur.Namespace}, chart)
		// The release a run started on stays its release.
		r.Name, r.Namespace = cur.Name, cur.Namespace
		return &r
	}
	if p.OperatorRelease != nil {
		p.OperatorRelease = refresh(p.OperatorRelease, rel.Operator, "rook-ceph")
	}
	if p.ClusterRelease != nil {
		p.ClusterRelease = refresh(p.ClusterRelease, rel.Cluster, "rook-ceph-cluster")
	}
}
