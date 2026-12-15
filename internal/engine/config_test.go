package engine

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFileGates(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte("gates:\n  csiServiceAccountPrefix: ceph-csi-\n  fsDegradedFor: 5m\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Gates.CSIServiceAccountPrefix; got != "ceph-csi-" {
		t.Errorf("csiServiceAccountPrefix = %q, want ceph-csi-", got)
	}
}
