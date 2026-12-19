package mlnodeapi

import (
	"context"
	"errors"
	"net/http"
)

// Ready reports whether the ML node says it is ready to take traffic. A 503 answer is a clean "not ready".
func (c *Client) Ready(ctx context.Context) (bool, error) {
	err := c.do(ctx, c.probe("ready", c.endpoint.ControlURL, "/readyz"))
	var status *StatusError
	if errors.As(err, &status) && status.Code == http.StatusServiceUnavailable {
		return false, nil
	}
	return err == nil, err
}

// ServingHealth succeeds when the serving plane answers GET /health with 200.
func (c *Client) ServingHealth(ctx context.Context) error {
	return c.do(ctx, c.probe("serving_health", c.endpoint.ServingURL, "/health"))
}
