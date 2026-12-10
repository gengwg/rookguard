// Package version parses the Rook and Ceph versions rookguard compares.
package version

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// V is a major.minor.patch version. Build suffixes ("-0", "-20260818") are dropped.
type V struct {
	Major, Minor, Patch int
}

var re = regexp.MustCompile(`^v?(\d+)\.(\d+)(?:\.(\d+))?`)

// Parse reads "v1.20.10", "1.20.10", "19.2.7-0" or "v19.2.7-20260818".
func Parse(s string) (V, error) {
	m := re.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return V{}, fmt.Errorf("not a version: %q", s)
	}
	var v V
	v.Major, _ = strconv.Atoi(m[1])
	v.Minor, _ = strconv.Atoi(m[2])
	if m[3] != "" {
		v.Patch, _ = strconv.Atoi(m[3])
	}
	return v, nil
}

// FromImage returns the version in an image reference's tag,
// e.g. "quay.io/ceph/ceph:v19.2.7" or "docker.io/rook/ceph:v1.20.10@sha256:...".
func FromImage(image string) (V, error) {
	ref := image
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	i := strings.LastIndex(ref, ":")
	if i < 0 || strings.Contains(ref[i:], "/") {
		return V{}, fmt.Errorf("image %q has no tag", image)
	}
	return Parse(ref[i+1:])
}

func (v V) String() string { return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch) }

// Compare returns -1, 0 or 1.
func (v V) Compare(o V) int {
	switch {
	case v.Major != o.Major:
		return sign(v.Major - o.Major)
	case v.Minor != o.Minor:
		return sign(v.Minor - o.Minor)
	default:
		return sign(v.Patch - o.Patch)
	}
}

func (v V) Less(o V) bool { return v.Compare(o) < 0 }

func sign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	}
	return 0
}

// Minimums for the AES256K cephx key type and daemon key rotation, from Rook's
// CVE-2025-30156 advisory (2026-08-19) and its "CephX Keys and Rotation" page.
// A release line not listed here does not support rotation.
var (
	rookRotationMin = map[[2]int]V{
		{1, 19}: {1, 19, 10},
		{1, 20}: {1, 20, 6},
	}
	cephRotationMin = map[int]V{
		19: {19, 2, 6}, // Squid
		20: {20, 2, 4}, // Tentacle
	}
)

// RookSupportsRotation reports whether a Rook operator version can rotate
// daemon keys to AES256K. Releases newer than the listed lines are assumed to.
func RookSupportsRotation(v V) bool {
	if m, ok := rookRotationMin[[2]int{v.Major, v.Minor}]; ok {
		return !v.Less(m)
	}
	return v.Major > 1 || (v.Major == 1 && v.Minor > 20)
}

// CephSupportsRotation reports whether a Ceph version has the AES256K key type.
func CephSupportsRotation(v V) bool {
	if m, ok := cephRotationMin[v.Major]; ok {
		return !v.Less(m)
	}
	return v.Major > 20
}

// RookUpgradeAllowed reports whether Rook can go from cur to target in one
// step: same minor, or the next minor, never backwards.
func RookUpgradeAllowed(cur, target V) bool {
	if target.Less(cur) {
		return false
	}
	return target.Major == cur.Major && target.Minor-cur.Minor <= 1
}
