// Package observe implements passive runtime AST skeleton observation and
// pre-buffer sanitized traffic capture middleware (F35).
package observe

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	EnvObserveMode                = "BRIDGE_OBSERVE_MODE"
	EnvObserveOut                 = "BRIDGE_OBSERVE_OUT"
	EnvObserveSampleRate          = "BRIDGE_OBSERVE_SAMPLE_RATE"
	EnvObserveAlwaysCaptureErrors = "BRIDGE_OBSERVE_ALWAYS_CAPTURE_ERRORS"

	ModeOff             = "off"
	ModePassive         = "passive"
	ModeRecordSanitized = "record_sanitized"
	ModeRecordErrors    = "record_errors"

	DefaultSampleRate    = 0.1
	DefaultFlushInterval = 10 * time.Second
	DefaultRingCapacity  = 1024
	DefaultMaxBodyBytes  = 64 * 1024
)

// Config configures runtime observation and sanitized capture.
type Config struct {
	Mode                string
	OutPath             string
	SampleRate          float64
	AlwaysCaptureErrors bool
	FlushInterval       time.Duration
	RingCapacity        int
	MaxBodyBytes        int
}

// DefaultConfig returns the production default (ModeOff, zero overhead;
// AlwaysCaptureErrors defaults to true when record_sanitized is enabled).
func DefaultConfig() Config {
	return Config{
		Mode:                ModeOff,
		SampleRate:          DefaultSampleRate,
		AlwaysCaptureErrors: true,
		FlushInterval:       DefaultFlushInterval,
		RingCapacity:        DefaultRingCapacity,
		MaxBodyBytes:        DefaultMaxBodyBytes,
	}
}

// ConfigFromLookup parses observe configuration from lookup, failing closed on
// invalid mode or out-of-range sample rate.
func ConfigFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := DefaultConfig()
	if lookup == nil {
		return cfg, nil
	}
	if raw, ok := lookup(EnvObserveMode); ok && strings.TrimSpace(raw) != "" {
		cfg.Mode = strings.ToLower(strings.TrimSpace(raw))
	}
	if raw, ok := lookup(EnvObserveOut); ok {
		cfg.OutPath = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvObserveSampleRate); ok && strings.TrimSpace(raw) != "" {
		r, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil || math.IsNaN(r) || math.IsInf(r, 0) || r < 0.0 || r > 1.0 {
			return Config{}, fmt.Errorf("observe: invalid %s=%q (must be in [0.0, 1.0])", EnvObserveSampleRate, raw)
		}
		cfg.SampleRate = r
	}
	if raw, ok := lookup(EnvObserveAlwaysCaptureErrors); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("observe: invalid boolean for %s=%q: %w", EnvObserveAlwaysCaptureErrors, raw, err)
		}
		cfg.AlwaysCaptureErrors = v
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks Config invariants. Zero-value Config{} is treated as ModeOff.
func (c Config) Validate() error {
	mode := strings.ToLower(strings.TrimSpace(c.Mode))
	if mode == "" {
		mode = ModeOff
	}
	switch mode {
	case ModeOff, ModePassive, ModeRecordSanitized, ModeRecordErrors:
	default:
		return fmt.Errorf("observe: invalid %s=%q (expected %q, %q, %q, or %q)", EnvObserveMode, c.Mode, ModeOff, ModePassive, ModeRecordSanitized, ModeRecordErrors)
	}
	if math.IsNaN(c.SampleRate) || math.IsInf(c.SampleRate, 0) || c.SampleRate < 0.0 || c.SampleRate > 1.0 {
		return fmt.Errorf("observe: SampleRate must be in [0.0, 1.0], got %v", c.SampleRate)
	}
	if c.FlushInterval < 0 {
		return fmt.Errorf("observe: FlushInterval must be non-negative, got %v", c.FlushInterval)
	}
	if c.RingCapacity < 0 {
		return fmt.Errorf("observe: RingCapacity must be non-negative, got %d", c.RingCapacity)
	}
	if c.MaxBodyBytes < 0 {
		return fmt.Errorf("observe: MaxBodyBytes must be non-negative, got %d", c.MaxBodyBytes)
	}
	return nil
}

func (c Config) effectiveMode() string {
	m := strings.ToLower(strings.TrimSpace(c.Mode))
	if m == "" {
		return ModeOff
	}
	return m
}
