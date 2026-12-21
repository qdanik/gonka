package mlnode

import "testing"

const testShare = 0.25

func servingStatus(health Health) Status {
	return Status{Node: "n1", Health: health, Observed: ModeInference, ValidationInference: CapabilityYes}
}

// Test flow:
// 1. Ask for the cap of several configured limits at a quarter share.
// 2. Assert it is the floor of a quarter, at least one, and never above the limit.
func TestValidationInferenceCap(t *testing.T) {
	cases := []struct{ configured, want int }{{0, 0}, {1, 1}, {3, 1}, {4, 1}, {8, 2}, {10, 2}, {100, 25}}
	for _, tc := range cases {
		if got := validationInferenceCap(tc.configured, testShare); got != tc.want {
			t.Errorf("validationInferenceCap(%d) = %d, want %d", tc.configured, got, tc.want)
		}
	}
}

// Test flow:
// 1. Build a status for each row of the admission table.
// 2. admit it with a configured limit of 8.
// 3. Assert routable, limit and rank match the row.
func TestAdmitFollowsTheAdmissionTable(t *testing.T) {
	validating := func(health Health, outstanding int) Status {
		s := servingStatus(health)
		s.ValidationOutstanding = outstanding
		return s
	}
	cases := []struct {
		name         string
		status       Status
		desired      Mode
		wantRoutable bool
		wantMax      int
		wantRank     Rank
	}{
		{"inference ok", servingStatus(HealthOK), ModeInference, true, 8, RankNormal},
		{"inference suspect", servingStatus(HealthSuspect), ModeInference, true, 8, RankSuspect},
		{"validate capable ok, nothing outstanding", validating(HealthOK, 0), ModePoCValidate, true, 8, RankNormal},
		{"validate capable ok, outstanding", validating(HealthOK, 3), ModePoCValidate, true, 2, RankValidating},
		{"inference suspect, serving plane not answering", func() Status { s := servingStatus(HealthSuspect); s.ServingUnanswered = true; return s }(), ModeInference, false, 0, 0},
		{"validate capable suspect, serving plane not answering", func() Status { s := validating(HealthSuspect, 0); s.ServingUnanswered = true; return s }(), ModePoCValidate, false, 0, 0},
		{"validate capable suspect, outstanding", validating(HealthSuspect, 3), ModePoCValidate, true, 2, RankSuspect},
		{"validate capable suspect, nothing outstanding", validating(HealthSuspect, 0), ModePoCValidate, true, 8, RankSuspect},
		{"validate capability no", func() Status { s := validating(HealthOK, 0); s.ValidationInference = CapabilityNo; return s }(), ModePoCValidate, false, 0, 0},
		{"validate capability unknown (stale)", func() Status { s := validating(HealthOK, 0); s.ValidationInference = CapabilityUnknown; return s }(), ModePoCValidate, false, 0, 0},
		{"validate capable but failing", validating(HealthFailing, 0), ModePoCValidate, false, 0, 0},
		{"inference failing", servingStatus(HealthFailing), ModeInference, false, 0, 0},
		{"inference restarting", servingStatus(HealthRestarting), ModeInference, false, 0, 0},
		{"inference down", servingStatus(HealthDown), ModeInference, false, 0, 0},
		{"inference unknown", servingStatus(HealthUnknown), ModeInference, false, 0, 0},
		{"poc generate", servingStatus(HealthOK), ModePoCGenerate, false, 0, 0},
		{"stopped", servingStatus(HealthOK), ModeStopped, false, 0, 0},
		{"inference but vLLM not up", func() Status { s := servingStatus(HealthOK); s.Observed = ModeStopped; return s }(), ModeInference, false, 0, 0},
		{"inference while a redeploy runs", func() Status { s := servingStatus(HealthOK); s.Acting = ActionInferenceUp; return s }(), ModeInference, false, 0, 0},
		{"inference while PoC still generating", func() Status { s := servingStatus(HealthOK); s.PoCStatus = pocStatusGenerating; return s }(), ModeInference, false, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := admit(tc.status, tc.desired, 8, testShare)

			if got.Routable != tc.wantRoutable {
				t.Fatalf("Routable = %v (%s), want %v", got.Routable, got.Reason, tc.wantRoutable)
			}
			if tc.wantRoutable && (got.MaxConcurrent != tc.wantMax || got.Rank != tc.wantRank) {
				t.Fatalf("MaxConcurrent = %d, Rank = %v; want %d, %v", got.MaxConcurrent, got.Rank, tc.wantMax, tc.wantRank)
			}
		})
	}
}

// Test flow:
// 1. admit a node with no capability in the inference phase and in validation.
// 2. Assert it is routable for inference and not routable during validation.
func TestNodeWithoutCapabilityIsRoutableOnlyForInference(t *testing.T) {
	status := servingStatus(HealthOK)
	status.ValidationInference = CapabilityNo

	if got := admit(status, ModeInference, 8, testShare); !got.Routable || got.MaxConcurrent != 8 {
		t.Fatalf("inference phase: %+v", got)
	}
	if got := admit(status, ModePoCValidate, 8, testShare); got.Routable {
		t.Fatalf("validation phase: routable without the capability")
	}
}

// Test flow:
// 1. Build statuses with each health value, desired inference or PoC.
// 2. Map them to the chain status.
// 3. Assert OK and Suspect follow the desired mode, Failing, Restarting and Down are FAILED and Unknown is UNKNOWN.
// 4. Assert a Suspect node whose serving plane does not answer still reports its desired mode.
func TestHardwareStatusMapsEveryHealth(t *testing.T) {
	cases := []struct {
		health  Health
		desired Mode
		want    string
	}{
		{HealthOK, ModeInference, "INFERENCE"},
		{HealthSuspect, ModeInference, "INFERENCE"},
		{HealthOK, ModePoCGenerate, "POC"},
		{HealthSuspect, ModePoCValidate, "POC"},
		{HealthOK, ModeStopped, "STOPPED"},
		{HealthFailing, ModeInference, "FAILED"},
		{HealthRestarting, ModeInference, "FAILED"},
		{HealthDown, ModePoCValidate, "FAILED"},
		{HealthUnknown, ModeInference, "UNKNOWN"},
	}
	for _, tc := range cases {
		got := Status{Health: tc.health, Desired: tc.desired}.HardwareStatus().String()
		if got != tc.want {
			t.Errorf("health %v desired %v: %s, want %s", tc.health, tc.desired, got, tc.want)
		}
	}
	if got := (Status{Health: HealthSuspect, Desired: ModeInference, ServingUnanswered: true}).HardwareStatus().String(); got != "INFERENCE" {
		t.Errorf("suspect with no serving answer: %s, want INFERENCE", got)
	}
}

// Test flow:
// 1. Map OK and Suspect statuses whose last action failed while the node is not yet what Desired asks for, and one that is converged.
// 2. Assert the first two are FAILED and the converged one follows its desired mode.
func TestHardwareStatusReportsAFailedActionAsFailed(t *testing.T) {
	failed := Status{Health: HealthOK, Desired: ModeInference, ActionFailed: true}
	suspect := Status{Health: HealthSuspect, Desired: ModePoCGenerate, ActionFailed: true}
	healed := Status{Health: HealthOK, Desired: ModeInference}

	if got := failed.HardwareStatus().String(); got != "FAILED" {
		t.Errorf("OK with a failed action: %s, want FAILED", got)
	}
	if got := suspect.HardwareStatus().String(); got != "FAILED" {
		t.Errorf("Suspect with a failed action: %s, want FAILED", got)
	}
	if got := healed.HardwareStatus().String(); got != "INFERENCE" {
		t.Errorf("OK without a failed action: %s, want INFERENCE", got)
	}
}
