package mlnodelink

// nodeProgress is what the link itself remembers about the work it did on a node.
// Zero means unknown, as after a dapi restart.
type nodeProgress struct {
	DeployedFingerprint string
	// RestartPending is set when the verdict enters Restarting and cleared when the restart starts.
	RestartPending  bool
	PoCStartedStage int64
	PoCStoppedStage int64
}

// Zero values of nodeProgress and Status fields that mean the link does not know.
const (
	unknownStage       int64 = 0
	unknownLoadedModel       = ""
	unknownFingerprint       = ""
)

// planAction returns the next action for a node, or [ActionNone].
func planAction(desired Desired, s Status, progress nodeProgress) ActionKind {
	if s.Health == HealthDown || s.Health == HealthUnknown {
		return ActionNone
	}
	if s.Acting != ActionNone {
		return ActionNone
	}
	if s.Health == HealthRestarting && progress.RestartPending && desired.Mode.runsVLLM() {
		return ActionRestart
	}
	kind := planMode(desired, s, progress)
	// A Failing or Restarting node gets vLLM back only through a restart, which backoff and the fleet cap govern.
	if kind == ActionInferenceUp && (s.Health == HealthFailing || s.Health == HealthRestarting) {
		return ActionNone
	}
	// A PoC stop would end the validation jobs the node still holds, so it waits until they are answered or expired.
	if kind == ActionPoCStop && desired.Mode == ModePoCValidate && s.ValidationOutstanding > 0 {
		return ActionNone
	}
	return kind
}

// planMode converges the mode alone, whatever the health.
func planMode(desired Desired, s Status, progress nodeProgress) ActionKind {
	switch desired.Mode {
	case ModeInference:
		if s.Observed == ModeInference && deploymentMatches(desired.Deployment, s, progress) {
			if s.pocActive() {
				return ActionKeepInference
			}
			return ActionNone
		}
		return ActionInferenceUp
	case ModePoCGenerate:
		return planPoCGenerate(desired, s, progress)
	case ModePoCValidate:
		if s.Observed != ModeInference {
			return ActionInferenceUp
		}
		if progress.PoCStoppedStage != desired.Stage {
			return ActionPoCStop
		}
		return ActionNone
	case ModeStopped:
		if s.Observed != ModeStopped {
			return ActionStop
		}
	}
	return ActionNone
}

func planPoCGenerate(desired Desired, s Status, progress nodeProgress) ActionKind {
	if desired.PoC == nil {
		return ActionNone
	}
	if desired.PoC.WindDown {
		if s.pocActive() {
			return ActionPoCStop
		}
		return ActionNone
	}
	sameStage := startedSameStage(desired, progress)
	if s.PoCStatus == pocStatusGenerating && sameStage {
		return ActionNone
	}
	return ActionPoCStart
}

// startedSameStage reports whether the PoC the link started is for the desired stage; a PoC of unknown stage counts as the same.
func startedSameStage(desired Desired, progress nodeProgress) bool {
	return progress.PoCStartedStage == desired.Stage || progress.PoCStartedStage == unknownStage
}

func deploymentMatches(want Deployment, s Status, progress nodeProgress) bool {
	if s.LoadedModel != unknownLoadedModel && s.LoadedModel != want.LoadModel {
		return false
	}
	return progress.DeployedFingerprint == unknownFingerprint || progress.DeployedFingerprint == want.Fingerprint
}

// converged reports whether the node already is what desired asks for.
func converged(desired Desired, s Status, progress nodeProgress) bool {
	if s.Health == HealthUnknown || s.Health == HealthDown || s.Acting != ActionNone {
		return false
	}
	return planMode(desired, s, progress) == ActionNone
}
