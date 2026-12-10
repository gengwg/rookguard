package version

import "testing"

func TestParse(t *testing.T) {
	for in, want := range map[string]V{
		"v1.20.10":         {1, 20, 10},
		"1.20.10":          {1, 20, 10},
		"19.2.7-0":         {19, 2, 7},
		"v19.2.6-20260818": {19, 2, 6},
		"v20.2":            {20, 2, 0},
	} {
		got, err := Parse(in)
		if err != nil || got != want {
			t.Errorf("Parse(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := Parse("latest"); err == nil {
		t.Error("Parse(latest) should fail")
	}
}

func TestFromImage(t *testing.T) {
	for in, want := range map[string]V{
		"quay.io/ceph/ceph:v19.2.7":                      {19, 2, 7},
		"docker.io/rook/ceph:v1.20.10":                   {1, 20, 10},
		"registry:5000/rook/ceph:v1.20.10@sha256:abcdef": {1, 20, 10},
	} {
		got, err := FromImage(in)
		if err != nil || got != want {
			t.Errorf("FromImage(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"quay.io/ceph/ceph", "registry:5000/ceph"} {
		if _, err := FromImage(in); err == nil {
			t.Errorf("FromImage(%q) should fail", in)
		}
	}
}

func TestRotationSupport(t *testing.T) {
	cases := []struct {
		v    string
		rook bool
	}{
		{"v1.20.0", false}, {"v1.20.5", false}, {"v1.20.6", true}, {"v1.20.10", true},
		{"v1.19.9", false}, {"v1.19.10", true}, {"v1.18.11", false}, {"v1.21.0", true},
	}
	for _, c := range cases {
		v, _ := Parse(c.v)
		if got := RookSupportsRotation(v); got != c.rook {
			t.Errorf("RookSupportsRotation(%s) = %v", c.v, got)
		}
	}
	ceph := map[string]bool{"19.2.3": false, "19.2.6": true, "19.2.7": true, "20.2.3": false, "20.2.4": true, "18.2.4": false, "21.2.0": true}
	for s, want := range ceph {
		v, _ := Parse(s)
		if got := CephSupportsRotation(v); got != want {
			t.Errorf("CephSupportsRotation(%s) = %v", s, got)
		}
	}
}

func TestRookUpgradeAllowed(t *testing.T) {
	p := func(s string) V { v, _ := Parse(s); return v }
	cases := []struct {
		cur, target string
		ok          bool
	}{
		{"1.20.0", "1.20.10", true},
		{"1.19.6", "1.20.10", true},
		{"1.18.7", "1.20.10", false},
		{"1.20.10", "1.20.0", false},
		{"1.20.10", "1.20.10", true},
	}
	for _, c := range cases {
		if got := RookUpgradeAllowed(p(c.cur), p(c.target)); got != c.ok {
			t.Errorf("RookUpgradeAllowed(%s, %s) = %v", c.cur, c.target, got)
		}
	}
}
