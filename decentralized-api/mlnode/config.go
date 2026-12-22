package mlnode

import (
	"errors"
	"fmt"
	"time"
)

// Probing and health thresholds. The defaults are the values of [DefaultConfig].
const (
	defaultProbeInterval  = 5 * time.Second
	suspectProbeInterval  = 2 * time.Second
	defaultControlTimeout = 2 * time.Second
	defaultServingTimeout = 5 * time.Second

	errorWindowSpan = 15 * time.Second
	errorsToRestart = 3
	errorCoalesce   = time.Second
	// servingProbeMaxGap is the longest a healthy node under successful traffic goes without a serving probe.
	servingProbeMaxGap = errorWindowSpan

	controlMissesToDown  = 3
	successesToLeaveDown = 2
)

// Restart limits.
const (
	restartBackoffBase  = time.Minute
	restartBackoffMax   = 15 * time.Minute
	restartBackoffReset = 30 * time.Minute
	restartCapFraction  = 0.25
	// minimumRestartCap lets a fleet of one node restart.
	minimumRestartCap = 1
	// restartBackoffFactor multiplies the backoff for each consecutive restart of one node.
	restartBackoffFactor = 2
	// restartConfirmTimeout bounds how long a finished restart waits for a healthy serving probe.
	restartConfirmTimeout = time.Minute
)

// A restart whose stop finds the ML node unavailable is retried restartStopRetries times, restartStopRetryDelay apart, before it backs off: at least a minute of a booting ML node, at one stop request per try.
const (
	restartStopRetryDelay = 5 * time.Second
	restartStopRetries    = 12
)

// Deadlines of the calls an action makes to an ML node.
const (
	// actionRetryDelay is the wait before a failed action is tried again.
	actionRetryDelay   = 30 * time.Second
	stopTimeout        = 2 * time.Minute
	inferenceUpTimeout = 15 * time.Minute
	pocCommandTimeout  = 30 * time.Second
	// modelCheckTimeout bounds the serving check, the model status check and the download start of a redeploy.
	modelCheckTimeout         = 30 * time.Second
	validationDispatchTimeout = 20 * time.Second
)

// Validation inference limits.
const (
	defaultValidationInferenceShare = 0.25
	validationJobExpiry             = 5 * time.Minute
	capabilityMaxAge                = 15 * time.Second
)

// Event stream timing; see "Event stream" in proposals/mlnode-link/README.md.
const (
	streamControlProbeInterval = 30 * time.Second
	streamHelloTimeout         = 5 * time.Second
	streamHeartbeatInterval    = 2 * time.Second
	streamHeartbeatMisses      = 3
	streamLostAfter            = streamHeartbeatMisses * streamHeartbeatInterval
	streamReconnectBase        = time.Second
	streamReconnectMax         = 30 * time.Second
	streamReconnectJitter      = 0.5
)

// Config holds the tunable thresholds of the link. The rest are constants of the package.
// The caller supplies it; apiconfig reads the keys.
type Config struct {
	ProbeInterval            time.Duration
	ControlTimeout           time.Duration
	ServingTimeout           time.Duration
	ValidationInferenceShare float64
	EventStreamEnabled       bool
}

// DefaultConfig returns the defaults.
func DefaultConfig() Config {
	return Config{
		ProbeInterval:            defaultProbeInterval,
		ControlTimeout:           defaultControlTimeout,
		ServingTimeout:           defaultServingTimeout,
		ValidationInferenceShare: defaultValidationInferenceShare,
		EventStreamEnabled:       true,
	}
}

// Validate rejects values that would make probing unreliable.
// The control timeout is at most half the probe interval, so a hung control probe stretches the probe period by at most half.
// The failed serving probes that trigger a restart must fit in the error window, or a hung vLLM is never restarted.
func (c Config) Validate() error {
	if c.ProbeInterval <= 0 || c.ControlTimeout <= 0 || c.ServingTimeout <= 0 {
		return errors.New("probe interval and timeouts must be positive")
	}
	if c.ControlTimeout > c.ProbeInterval/2 {
		return fmt.Errorf("control timeout %s exceeds half the probe interval %s", c.ControlTimeout, c.ProbeInterval)
	}
	// A Suspect node is probed again one suspect interval after each failed probe returns, so failures land one timeout plus that interval apart.
	if span := (errorsToRestart - 1) * (c.ServingTimeout + suspectProbeInterval); span >= errorWindowSpan {
		return fmt.Errorf("serving timeout %s is too long: %d failed serving probes span %s, which must stay under the %s error window", c.ServingTimeout, errorsToRestart, span, errorWindowSpan)
	}
	if c.ValidationInferenceShare <= 0 || c.ValidationInferenceShare > 1 {
		return fmt.Errorf("validation inference share %v is outside (0, 1]", c.ValidationInferenceShare)
	}
	return nil
}
