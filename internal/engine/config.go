package engine

import (
	"fmt"
	"os"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/gengwg/rookguard/internal/gate"
)

// File is the YAML form of Config, used by the CLI's --config and inside the
// controller's StorageUpgradePolicy. Durations are Go duration strings.
type File struct {
	Gates struct {
		AllowedErrChecks        []string `json:"allowedErrChecks,omitempty"`
		BlockingWarnChecks      []string `json:"blockingWarnChecks,omitempty"`
		AllowEncryptedOSDs      bool     `json:"allowEncryptedOSDs,omitempty"`
		MaxOSDsDown             *int     `json:"maxOSDsDown,omitempty"`
		MaxPGsNotActivePercent  *float64 `json:"maxPGsNotActivePercent,omitempty"`
		SustainedFor            string   `json:"sustainedFor,omitempty"`
		FSDegradedFor           string   `json:"fsDegradedFor,omitempty"`
		CSIServiceAccountPrefix string   `json:"csiServiceAccountPrefix,omitempty"`
	} `json:"gates,omitempty"`
	Releases         Releases  `json:"releases,omitempty"`
	Smoke            SmokeSpec `json:"smoke,omitempty"`
	MaxDuration      string    `json:"maxDuration,omitempty"`
	MaxPause         string    `json:"maxPause,omitempty"`
	AllowGitOpsDrift bool      `json:"allowGitOpsDrift,omitempty"`
}

// Config converts the file form, checking durations.
func (f File) Config() (Config, error) {
	c := Config{Releases: f.Releases, Smoke: f.Smoke}
	g := f.Gates
	c.Gates = gate.Gates{
		AllowedErrChecks: g.AllowedErrChecks, BlockingWarnChecks: g.BlockingWarnChecks,
		AllowEncryptedOSDs: g.AllowEncryptedOSDs, MaxOSDsDown: g.MaxOSDsDown,
		MaxPGsNotActivePercent: g.MaxPGsNotActivePercent, CSIServiceAccountPrefix: g.CSIServiceAccountPrefix,
	}
	if g.SustainedFor != "" {
		d, err := time.ParseDuration(g.SustainedFor)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("gates.sustainedFor %q: must be a positive duration", g.SustainedFor)
		}
		c.Gates.SustainedFor = d
	}
	if g.FSDegradedFor != "" {
		d, err := time.ParseDuration(g.FSDegradedFor)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("gates.fsDegradedFor %q: must be a positive duration", g.FSDegradedFor)
		}
		c.Gates.FSDegradedFor = d
	}
	c.MaxDuration = 12 * time.Hour
	if f.MaxDuration != "" {
		d, err := time.ParseDuration(f.MaxDuration)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("maxDuration %q: must be a positive duration", f.MaxDuration)
		}
		c.MaxDuration = d
	}
	c.MaxPause = 2 * time.Hour
	if f.MaxPause != "" {
		d, err := time.ParseDuration(f.MaxPause)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("maxPause %q: must be a positive duration", f.MaxPause)
		}
		c.MaxPause = d
	}
	c.Options.AllowGitOpsDrift = f.AllowGitOpsDrift
	return c, nil
}

// LoadFile reads a config file; an empty path gives the defaults.
func LoadFile(path string) (Config, error) {
	var f File
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return Config{}, err
		}
		if err := yaml.UnmarshalStrict(data, &f); err != nil {
			return Config{}, fmt.Errorf("%s: %w", path, err)
		}
	}
	return f.Config()
}
