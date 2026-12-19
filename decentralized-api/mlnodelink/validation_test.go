package mlnodelink

import "testing"

var jobA = JobKey{Stage: 100, Model: "model", Validatee: "key-a"}

func newLedger() *validationLedger {
	return newValidationLedger()
}

// Test flow:
// 1. Dispatch a job to a node and answer it by node id.
// 2. Assert the node had one outstanding job and none after the verdict.
func TestLedgerDispatchThenVerdictReachesZero(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))
	if got := ledger.Outstanding("n1", at(0)); got != 1 {
		t.Fatalf("outstanding after dispatch = %d, want 1", got)
	}

	owner, answered := ledger.Answered(jobA, "n1")

	if !answered || owner != "n1" || ledger.Outstanding("n1", at(0)) != 0 {
		t.Fatalf("Answered = %q, %v; outstanding %d; want n1, true, 0", owner, answered, ledger.Outstanding("n1", at(0)))
	}
}

// Test flow:
// 1. Dispatch a job and answer it twice.
// 2. Assert the second verdict changes nothing and the count never goes negative.
func TestLedgerDuplicateVerdictCountsOnce(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))
	ledger.Dispatched(JobKey{Stage: 100, Model: "model", Validatee: "key-b"}, "n1", at(0))

	ledger.Answered(jobA, "n1")
	_, again := ledger.Answered(jobA, "n1")

	if again || ledger.Outstanding("n1", at(0)) != 1 {
		t.Fatalf("duplicate answered = %v, outstanding = %d; want false, 1", again, ledger.Outstanding("n1", at(0)))
	}
}

// Test flow:
// 1. Never record a job whose dispatch failed.
// 2. Answer a verdict for it anyway.
// 3. Assert the ledger ignores it and holds nothing.
func TestLedgerIgnoresVerdictForJobNeverRecorded(t *testing.T) {
	ledger := newLedger()

	_, answered := ledger.Answered(jobA, "n1")

	if answered || ledger.Outstanding("n1", at(0)) != 0 {
		t.Fatalf("answered = %v, outstanding = %d; want false, 0", answered, ledger.Outstanding("n1", at(0)))
	}
}

// Test flow:
// 1. Dispatch the same key to one node and answer without a node id.
// 2. Dispatch the same key to a second node and answer without a node id.
// 3. Assert a unique holder is released and an ambiguous key releases nobody.
func TestLedgerVerdictWithoutNodeIdNeedsAUniqueMatch(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))
	if owner, answered := ledger.Answered(jobA, ""); !answered || owner != "n1" {
		t.Fatalf("unique match = %q, %v; want n1, true", owner, answered)
	}

	ledger.Dispatched(jobA, "n1", at(0))
	ledger.Dispatched(jobA, "n2", at(0))
	if _, answered := ledger.Answered(jobA, ""); answered {
		t.Fatal("an ambiguous verdict released a node")
	}
	if ledger.Outstanding("n1", at(0)) != 1 || ledger.Outstanding("n2", at(0)) != 1 {
		t.Fatalf("outstanding = %d, %d; want 1, 1", ledger.Outstanding("n1", at(0)), ledger.Outstanding("n2", at(0)))
	}
}

// Test flow:
// 1. Dispatch a job at t=0.
// 2. Expire just before and at the five minute limit.
// 3. Assert the job is held until the limit and released at it, naming the node.
func TestLedgerExpireReleasesALostJobAfterFiveMinutes(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))

	if changed := ledger.Expire(at(validationJobExpiry - 1)); len(changed) != 0 || ledger.Outstanding("n1", at(0)) != 1 {
		t.Fatalf("expired early: changed %v, outstanding %d", changed, ledger.Outstanding("n1", at(0)))
	}
	changed := ledger.Expire(at(validationJobExpiry))

	if len(changed) != 1 || changed[0] != "n1" || ledger.Outstanding("n1", at(0)) != 0 {
		t.Fatalf("changed = %v, outstanding = %d; want [n1], 0", changed, ledger.Outstanding("n1", at(0)))
	}
}

// Test flow:
// 1. Dispatch a job at t=0 and never expire it.
// 2. Count the node's outstanding jobs just before and at the five minute limit.
// 3. Assert the job counts until the limit and stops counting at it, with no Expire call in between.
func TestLedgerOutstandingIgnoresJobsOlderThanTheLimit(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))

	before := ledger.Outstanding("n1", at(validationJobExpiry-1))
	atLimit := ledger.Outstanding("n1", at(validationJobExpiry))

	if before != 1 || atLimit != 0 {
		t.Fatalf("outstanding just before the limit = %d, at it = %d; want 1, 0", before, atLimit)
	}
}

// Test flow:
// 1. Dispatch jobs of two stages to a node.
// 2. Forget the first stage.
// 3. Assert only the first stage's jobs are gone and the node is reported as changed.
func TestLedgerForgetClearsOneStage(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(JobKey{Stage: 1, Model: "m", Validatee: "a"}, "n1", at(0))
	ledger.Dispatched(JobKey{Stage: 2, Model: "m", Validatee: "a"}, "n1", at(0))

	changed := ledger.Forget(1)

	if len(changed) != 1 || changed[0] != "n1" || ledger.Outstanding("n1", at(0)) != 1 {
		t.Fatalf("changed = %v, outstanding = %d; want [n1], 1", changed, ledger.Outstanding("n1", at(0)))
	}
}

// Test flow:
// 1. Dispatch a job to one node and answer it naming another node.
// 2. Assert nothing is released: the executor named by the verdict does not hold the job.
func TestLedgerVerdictNamingTheWrongNodeReleasesNothing(t *testing.T) {
	ledger := newLedger()
	ledger.Dispatched(jobA, "n1", at(0))

	_, answered := ledger.Answered(jobA, "n2")

	if answered || ledger.Outstanding("n1", at(0)) != 1 {
		t.Fatalf("answered = %v, outstanding = %d; want false, 1", answered, ledger.Outstanding("n1", at(0)))
	}
}
