package mlnodeapi

import (
	"context"

	"decentralized-api/mlnodeclient"
)

type (
	// PoCInitRequest is the body of a PoC generation start.
	PoCInitRequest = mlnodeclient.PoCInitGenerateRequestV2
	// PoCGenerateRequest is the body of a generation or validation batch.
	PoCGenerateRequest = mlnodeclient.PoCGenerateRequestV2
	// PoCQueued is the answer to a batch request.
	PoCQueued = mlnodeclient.PoCGenerateResponseV2
	// PoCInitResult lists the per-backend results of a PoC start.
	PoCInitResult = mlnodeclient.PoCInitGenerateResponseV2
	// PoCStopResult lists the per-backend results of a PoC stop.
	PoCStopResult = mlnodeclient.PoCStopResponseV2
	// PoCStatus is the aggregate PoC status of the ML node.
	PoCStatus = mlnodeclient.PoCStatusResponseV2
	// ValidatedResult is the verdict the ML node posts back for a validation job.
	ValidatedResult = mlnodeclient.ValidatedResultV2
)

// PoCStatus reads the aggregate PoC status of the ML node's vLLM backends.
func (c *Client) PoCStatus(ctx context.Context) (PoCStatus, error) {
	var status PoCStatus
	r := c.probe("poc_status", c.endpoint.ControlURL, "/api/v1/inference/pow/status")
	r.result = &status
	return status, c.do(ctx, r)
}

// PoCInit starts PoC generation. The result lists per-backend successes and errors; the caller decides how much partial success it accepts.
func (c *Client) PoCInit(ctx context.Context, r PoCInitRequest) (PoCInitResult, error) {
	var result PoCInitResult
	req := c.action("poc_init", "/api/v1/inference/pow/init/generate", r)
	req.result = &result
	return result, c.do(ctx, req)
}

// PoCGenerate queues generation of the given nonces, or validation of the given artifacts.
func (c *Client) PoCGenerate(ctx context.Context, r PoCGenerateRequest) (PoCQueued, error) {
	var queued PoCQueued
	req := c.action("poc_generate", "/api/v1/inference/pow/generate", r)
	req.result = &queued
	return queued, c.do(ctx, req)
}

// PoCStop stops PoC generation; vLLM keeps running. The result lists per-backend successes and errors.
func (c *Client) PoCStop(ctx context.Context) (PoCStopResult, error) {
	var result PoCStopResult
	req := c.action("poc_stop", "/api/v1/inference/pow/stop", struct{}{})
	req.result = &result
	return result, c.do(ctx, req)
}
