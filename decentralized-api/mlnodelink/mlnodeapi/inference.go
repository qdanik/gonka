package mlnodeapi

import "context"

const inferenceUpDtype = "auto"

// Deployment is what vLLM should run.
type Deployment struct {
	GovernanceID string
	LoadModel    string
	// LoadCommit is the model revision the download check looks for; empty means the default revision. vLLM receives it through Args.
	LoadCommit  string
	Args        []string
	Fingerprint string
}

type inferenceUpBody struct {
	Model string   `json:"model"`
	Dtype string   `json:"dtype"`
	Args  []string `json:"additional_args"`
}

type modelsBody struct {
	Data []struct {
		ID string `json:"id"`
	} `json:"data"`
}

// Stop stops whatever the ML node is running.
func (c *Client) Stop(ctx context.Context) error {
	return c.do(ctx, c.action("stop", "/api/v1/stop", nil))
}

// InferenceUp starts vLLM with the given deployment.
func (c *Client) InferenceUp(ctx context.Context, d Deployment) error {
	body := inferenceUpBody{Model: d.LoadModel, Dtype: inferenceUpDtype, Args: d.Args}
	return c.do(ctx, c.action("inference_up", "/api/v1/inference/up", body))
}

// LoadedModels lists the model ids vLLM serves.
func (c *Client) LoadedModels(ctx context.Context) ([]string, error) {
	var models modelsBody
	r := c.probe("loaded_models", c.endpoint.ServingURL, "/v1/models")
	r.result = &models
	if err := c.do(ctx, r); err != nil {
		return nil, err
	}
	var ids []string
	for _, model := range models.Data {
		ids = append(ids, model.ID)
	}
	return ids, nil
}
