package mlnodelink

import (
	"testing"
	"time"
)

// Test flow:
// 1. Validate configs that break a rule: a control timeout above half the interval, a bad share, a non-positive timeout, a serving timeout too long for the error window.
// 2. Assert each is rejected.
func TestValidateRejectsBadValues(t *testing.T) {
	cases := map[string]func(*Config){
		"control timeout above half the interval": func(c *Config) { c.ControlTimeout = 3 * time.Second },
		"share above one":                         func(c *Config) { c.ValidationInferenceShare = 1.5 },
		"share zero":                              func(c *Config) { c.ValidationInferenceShare = 0 },
		"probe interval zero":                     func(c *Config) { c.ProbeInterval = 0 },
		"serving timeout zero":                    func(c *Config) { c.ServingTimeout = 0 },
		"serving timeout of 6s":                   func(c *Config) { c.ServingTimeout = 6 * time.Second },
	}
	for name, mutate := range cases {
		cfg := DefaultConfig()
		mutate(&cfg)
		if err := cfg.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Test flow:
// 1. Validate configs whose serving timeout sits around the bound where three failed serving probes no longer fit in the error window.
// 2. Assert 5 s and 5.4 s are accepted and 5.5 s is rejected.
func TestValidateServingTimeoutBound(t *testing.T) {
	cases := map[time.Duration]bool{
		5 * time.Second:         true,
		5400 * time.Millisecond: true,
		5500 * time.Millisecond: false,
	}
	for timeout, accepted := range cases {
		cfg := DefaultConfig()
		cfg.ServingTimeout = timeout
		if err := cfg.Validate(); (err == nil) != accepted {
			t.Errorf("serving timeout %s: err = %v, want accepted = %v", timeout, err, accepted)
		}
	}
}
