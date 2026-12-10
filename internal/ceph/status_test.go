package ceph

import (
	"os"
	"testing"
)

func load(t *testing.T, name string) Status {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHealthyErrOnly(t *testing.T) {
	s := load(t, "auth-err-clean.json")
	if got := s.CheckNames("HEALTH_ERR"); len(got) != 2 || got[0] != "AUTH_INSECURE_SERVICE_KEY_TYPE" || got[1] != "AUTH_INSECURE_SERVICE_TICKETS" {
		t.Fatalf("ERR checks = %v", got)
	}
	if s.CheckCount("AUTH_INSECURE_SERVICE_KEY_TYPE") != 2020 {
		t.Errorf("count = %d", s.CheckCount("AUTH_INSECURE_SERVICE_KEY_TYPE"))
	}
	if s.OSDsDown() != 0 || s.OSDsOut() != 0 || s.PGsNotClean() != 0 || !s.QuorumFull() {
		t.Errorf("expected clean: down=%d out=%d notclean=%d quorum=%v", s.OSDsDown(), s.OSDsOut(), s.PGsNotClean(), s.QuorumFull())
	}
}

func TestMidRestart(t *testing.T) {
	s := load(t, "mid-restart.json")
	if s.OSDsDown() != 20 {
		t.Errorf("down = %d", s.OSDsDown())
	}
	if s.PGsNotActive() != 390 {
		t.Errorf("not active = %d", s.PGsNotActive())
	}
	if p := s.PGsNotActivePercent(); p < 0.46 || p > 0.48 {
		t.Errorf("not active %% = %f", p)
	}
	if s.PGsNotClean() != 390+1200 {
		t.Errorf("not clean = %d", s.PGsNotClean())
	}
	if !s.Has("OSD_DOWN") || s.Has("SLOW_OPS") {
		t.Error("checks")
	}
}

func TestScrubbingIsClean(t *testing.T) {
	s := Status{}
	s.PGMap.NumPGs = 10
	s.PGMap.PGsByState = append(s.PGMap.PGsByState,
		struct {
			StateName string `json:"state_name"`
			Count     int    `json:"count"`
		}{"active+clean+scrubbing+deep", 4},
		struct {
			StateName string `json:"state_name"`
			Count     int    `json:"count"`
		}{"active+clean", 5},
		struct {
			StateName string `json:"state_name"`
			Count     int    `json:"count"`
		}{"active+clean+remapped", 1},
	)
	if s.PGsNotClean() != 1 {
		t.Errorf("not clean = %d", s.PGsNotClean())
	}
}

func TestMutedCheckIgnored(t *testing.T) {
	s := load(t, "muted.json")
	if len(s.CheckNames("HEALTH_WARN")) != 0 {
		t.Errorf("muted check listed: %v", s.CheckNames("HEALTH_WARN"))
	}
}

func TestParseRejectsGarbage(t *testing.T) {
	if _, err := Parse([]byte(`{"fsid":"x"}`)); err == nil {
		t.Error("expected error for output without health")
	}
	if _, err := Parse([]byte(`not json`)); err == nil {
		t.Error("expected error for non-JSON")
	}
}
