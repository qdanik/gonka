package mlnodeapi

import (
	"context"
)

// PoCStatus reads the aggregate PoC status of the ML node's vLLM backends.
func (c *Client) PoCStatus(ctx context.Context) (PoCStatusResponseV2, error) {
	var status PoCStatusResponseV2
	r := c.probe("poc_status", c.endpoint.ControlURL, "/api/v1/inference/pow/status")
	r.result = &status
	return status, c.do(ctx, r)
}

// PoCInit starts PoC generation. The result lists per-backend successes and errors; the caller decides how much partial success it accepts.
func (c *Client) PoCInit(ctx context.Context, r PoCInitGenerateRequestV2) (PoCInitGenerateResponseV2, error) {
	var result PoCInitGenerateResponseV2
	req := c.action("poc_init", "/api/v1/inference/pow/init/generate", r)
	req.result = &result
	return result, c.do(ctx, req)
}

// PoCGenerate queues generation of the given nonces, or validation of the given artifacts.
func (c *Client) PoCGenerate(ctx context.Context, r PoCGenerateRequestV2) (PoCGenerateResponseV2, error) {
	var queued PoCGenerateResponseV2
	req := c.action("poc_generate", "/api/v1/inference/pow/generate", r)
	req.result = &queued
	return queued, c.do(ctx, req)
}

// PoCStop stops PoC generation; vLLM keeps running. The result lists per-backend successes and errors.
func (c *Client) PoCStop(ctx context.Context) (PoCStopResponseV2, error) {
	var result PoCStopResponseV2
	req := c.action("poc_stop", "/api/v1/inference/pow/stop", struct{}{})
	req.result = &result
	return result, c.do(ctx, req)
}
