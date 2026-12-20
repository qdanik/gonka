package poc

import (
	"context"
	"testing"
	"time"

	"decentralized-api/mlnodelink"

	"github.com/stretchr/testify/require"
)

// recordingAfter is an injected clock that records the delays it was asked for and fires at once.
type recordingAfter struct {
	delays []time.Duration
}

func (r *recordingAfter) after(delay time.Duration) <-chan time.Time {
	r.delays = append(r.delays, delay)
	return instantAfter(delay)
}

// appearingLink lists no executor until it has been asked more than appearAfter times.
type appearingLink struct {
	stubLink
	appearAfter int
}

func (a *appearingLink) ValidationExecutors(model string) []mlnodelink.NodeID {
	a.stubLink.ValidationExecutors(model)
	if a.executorQueries <= a.appearAfter {
		return nil
	}
	return []mlnodelink.NodeID{stubExecutor}
}

// Test flow:
// 1. Dispatch three validation items to a link that lists two executors.
// 2. Assert the items go to the executors in turn, each job carries its stage, model and validatee key, and the request counts both executors.
func TestDispatchRoundRobinsOverTheExecutorsAndKeysTheJob(t *testing.T) {
	link := linkWithExecutors("test-model", "node-1", "node-2")
	v := &OffChainValidator{link: link, callbackUrl: "http://callback"}
	nodeCounter := 0

	for range 3 {
		work := testWork()
		work.verified = []VerifiedArtifact{{LeafIndex: 0, Nonce: 1}}
		result := v.dispatchToMLNode(context.Background(), &work, &nodeCounter, 1000, "start-hash", testModelPocParams())
		require.Equal(t, validateDispatched, result)
	}

	require.Equal(t, []mlnodelink.NodeID{"node-1", "node-2", "node-1"}, link.dispatchedTo)
	require.Equal(t, mlnodelink.JobKey{Stage: 1000, Model: "test-model", Validatee: "testpubkey"}, link.jobs[0].Key)
	require.Equal(t, 2, link.jobs[0].Request.NodeCount)
	require.Equal(t, int64(1000), link.jobs[0].Request.BlockHeight)
}

// Test flow:
// 1. Wait for executors on a link that lists none, with an injected clock.
// 2. Assert it gives up after the configured number of checks, having waited the configured delay between them and no more.
func TestWaitForExecutorsGivesUpAfterTheConfiguredRetries(t *testing.T) {
	clock := &recordingAfter{}
	link := &stubLink{}
	v := &OffChainValidator{link: link, after: clock.after}

	found := v.waitForExecutors([]string{"test-model"}, 1000)

	require.False(t, found)
	require.Equal(t, POC_VALIDATE_GET_NODES_RETRIES, link.executorQueries)
	require.Len(t, clock.delays, POC_VALIDATE_GET_NODES_RETRIES-1)
	for _, delay := range clock.delays {
		require.Equal(t, POC_VALIDATE_GET_NODES_RETRY_DELAY, delay)
	}
}

// Test flow:
// 1. Wait for executors of two models on a link that lists one only after two checks of both models.
// 2. Assert the wait ends as soon as the executor appears, after two delays.
func TestWaitForExecutorsReturnsWhenAnExecutorAppears(t *testing.T) {
	clock := &recordingAfter{}
	link := &appearingLink{appearAfter: 4}
	v := &OffChainValidator{link: link, after: clock.after}

	found := v.waitForExecutors([]string{"model-a", "test-model"}, 1000)

	require.True(t, found)
	require.Len(t, clock.delays, 2)
}
