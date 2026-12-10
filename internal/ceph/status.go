// Package ceph parses the output of `ceph status --format json` into the
// counts rookguard's gates read. It has no Kubernetes dependencies.
package ceph

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Check is one health check, as in `ceph status`'s health.checks map.
type Check struct {
	Severity string `json:"severity"`
	Summary  struct {
		Message string `json:"message"`
		Count   int    `json:"count"`
	} `json:"summary"`
	Muted bool `json:"muted"`
}

// Status is the subset of `ceph status --format json` rookguard uses.
type Status struct {
	Health struct {
		Status string           `json:"status"`
		Checks map[string]Check `json:"checks"`
		// Mutes outlive their check when sticky.
		Mutes []struct {
			Code   string `json:"code"`
			Sticky bool   `json:"sticky"`
		} `json:"mutes"`
	} `json:"health"`
	QuorumNames []string `json:"quorum_names"`
	MonMap      struct {
		NumMons int `json:"num_mons"`
	} `json:"monmap"`
	OSDMap struct {
		NumOSDs   int `json:"num_osds"`
		NumUpOSDs int `json:"num_up_osds"`
		NumInOSDs int `json:"num_in_osds"`
	} `json:"osdmap"`
	PGMap struct {
		PGsByState []struct {
			StateName string `json:"state_name"`
			Count     int    `json:"count"`
		} `json:"pgs_by_state"`
		NumPGs        int     `json:"num_pgs"`
		DegradedRatio float64 `json:"degraded_ratio"`
		WriteBytesSec int64   `json:"write_bytes_sec"`
		ReadBytesSec  int64   `json:"read_bytes_sec"`
	} `json:"pgmap"`
}

// Parse reads `ceph status --format json`.
func Parse(data []byte) (Status, error) {
	var s Status
	if err := json.Unmarshal(data, &s); err != nil {
		return Status{}, fmt.Errorf("parse ceph status: %w", err)
	}
	if s.Health.Status == "" {
		return Status{}, fmt.Errorf("parse ceph status: no health status in output")
	}
	return s, nil
}

// CheckNames returns the names of unmuted checks at the given severity
// ("HEALTH_ERR" or "HEALTH_WARN"), sorted.
func (s Status) CheckNames(severity string) []string {
	var out []string
	for name, c := range s.Health.Checks {
		if c.Severity == severity && !c.Muted {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// AllCheckNames is CheckNames including muted checks.
func (s Status) AllCheckNames(severity string) []string {
	var out []string
	for name, c := range s.Health.Checks {
		if c.Severity == severity {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// CheckCount returns a check's summary count, or 0 when it is absent.
func (s Status) CheckCount(name string) int {
	return s.Health.Checks[name].Summary.Count
}

// Has reports whether an unmuted check is present.
func (s Status) Has(name string) bool {
	c, ok := s.Health.Checks[name]
	return ok && !c.Muted
}

// Muted reports whether a mute exists for the check code.
func (s Status) Muted(code string) bool {
	for _, m := range s.Health.Mutes {
		if m.Code == code {
			return true
		}
	}
	return false
}

// OSDsDown is the number of OSDs that exist but are not up.
func (s Status) OSDsDown() int { return s.OSDMap.NumOSDs - s.OSDMap.NumUpOSDs }

// OSDsOut is the number of OSDs that exist but are not in.
func (s Status) OSDsOut() int { return s.OSDMap.NumOSDs - s.OSDMap.NumInOSDs }

// PGsNotActive counts PGs whose state lacks "active".
func (s Status) PGsNotActive() int {
	n := 0
	for _, st := range s.PGMap.PGsByState {
		if !hasToken(st.StateName, "active") {
			n += st.Count
		}
	}
	return n
}

// PGsNotActivePercent is PGsNotActive as a percentage of all PGs.
func (s Status) PGsNotActivePercent() float64 {
	if s.PGMap.NumPGs == 0 {
		return 0
	}
	return 100 * float64(s.PGsNotActive()) / float64(s.PGMap.NumPGs)
}

// Clean states may also carry these tokens without being unhealthy.
var harmless = map[string]bool{"active": true, "clean": true, "scrubbing": true, "deep": true, "snaptrim": true, "snaptrim_wait": true}

// PGsNotClean counts PGs that are not active+clean (scrubbing and snap
// trimming still count as clean).
func (s Status) PGsNotClean() int {
	n := 0
	for _, st := range s.PGMap.PGsByState {
		if !hasToken(st.StateName, "active") || !hasToken(st.StateName, "clean") {
			n += st.Count
			continue
		}
		for _, tok := range strings.Split(st.StateName, "+") {
			if !harmless[tok] {
				n += st.Count
				break
			}
		}
	}
	return n
}

// QuorumFull reports whether every monitor is in quorum.
func (s Status) QuorumFull() bool {
	return s.MonMap.NumMons > 0 && len(s.QuorumNames) == s.MonMap.NumMons
}

func hasToken(state, tok string) bool {
	for _, t := range strings.Split(state, "+") {
		if t == tok {
			return true
		}
	}
	return false
}
