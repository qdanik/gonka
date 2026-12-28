package inference

import (
	"fmt"

	"common/logging"
	commonvalidation "common/validation"

	devshardpkg "devshard"
	"devshard/observability"

	"github.com/productscience/inference/x/inference/types"
)

type endJudge func(inferenceID string, promptPayload, responsePayload, replayResponse []byte, logprobsMode string) (commonvalidation.EndVerdict, commonvalidation.EndSignals)

// observeEnd counts and logs where a passing answer ended. It is log-only: it gets no verdict to change and survives a panic of the judge.
func (v *Validator) observeEnd(req devshardpkg.ValidateRequest, inferenceID string, promptPayload, responsePayload []byte,
	logprobsMode string, result commonvalidation.ValidationResult) {
	if v.endMode != EndValidationShadow {
		return
	}
	fields := []any{"subsystem", "validation", "inferenceId", inferenceID, "escrow", req.EscrowID,
		"executor", req.ExecutorAddress, "model", req.Model}
	defer func() {
		if r := recover(); r != nil {
			observability.IncValidationEnd(req.Model, string(commonvalidation.EndUnjudged), string(commonvalidation.EndCausePanic))
			logging.Warn("end of answer check failed", types.Validation, append(fields, "cause", fmt.Sprintf("panic: %v", r))...)
		}
	}()

	judge := v.judgeEnd
	if judge == nil {
		judge = commonvalidation.JudgeEnd
	}
	verdict, signals := judge(inferenceID, promptPayload, responsePayload, result.GetValidationResponseBytes(), logprobsMode)
	observability.IncValidationEnd(req.Model, string(verdict), string(signals.Cause))
	logging.Info("end of answer check", types.Validation, append(fields,
		"verdict", verdict, "cause", signals.Cause, "kind", signals.Kind,
		"gapNoisy", signals.GapNoisy, "gapPlain", signals.GapPlain,
		"noisyLimitExceeded", signals.NoisyLimitExceeded, "finishReason", signals.FinishReason,
		"temperature", optionalNumber(signals.Temperature), "topP", optionalNumber(signals.TopP), "topK", optionalNumber(signals.TopK))...)
}

func optionalNumber(value *float64) any {
	if value == nil {
		return "default"
	}
	return *value
}
