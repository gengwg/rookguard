package helmx

import "testing"

func TestUsesSSA(t *testing.T) {
	cases := []struct {
		setting, previous string
		want              bool
	}{
		{"true", "csa", true}, {"false", "ssa", false}, {"auto", "ssa", true},
		{"auto", "csa", false}, {"", "ssa", true}, {"", "", false},
	}
	for _, c := range cases {
		if got := usesSSA(c.setting, c.previous); got != c.want {
			t.Errorf("usesSSA(%q, %q) = %v", c.setting, c.previous, got)
		}
	}
}

func TestMerge(t *testing.T) {
	a := map[string]any{"cephClusterSpec": map[string]any{"mon": map[string]any{"count": 5}, "cephVersion": map[string]any{"image": "old"}}, "toolbox": map[string]any{"enabled": true}}
	b := map[string]any{"cephClusterSpec": map[string]any{"cephVersion": map[string]any{"image": "new"}}}
	m := Merge(a, b)
	spec := m["cephClusterSpec"].(map[string]any)
	if spec["cephVersion"].(map[string]any)["image"] != "new" || spec["mon"].(map[string]any)["count"] != 5 || m["toolbox"].(map[string]any)["enabled"] != true {
		t.Fatalf("merge = %v", m)
	}
	if a["cephClusterSpec"].(map[string]any)["cephVersion"].(map[string]any)["image"] != "old" {
		t.Fatal("merge modified its input")
	}
}
