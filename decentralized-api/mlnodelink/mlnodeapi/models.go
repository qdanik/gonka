package mlnodeapi

import (
	"context"
	"net/http"
)

const (
	modelStatusPath   = "/api/v1/models/status"
	modelDownloadPath = "/api/v1/models/download"
	modelDeletePath   = "/api/v1/models"
	modelListPath     = "/api/v1/models/list"
	modelSpacePath    = "/api/v1/models/space"
)

// CheckModelStatus reports whether the model is in the ML node's cache: DOWNLOADED, DOWNLOADING, NOT_FOUND or PARTIAL.
// An ML node without the endpoint yields [ErrNotImplemented].
func (c *Client) CheckModelStatus(ctx context.Context, model Model) (*ModelStatusResponse, error) {
	var status ModelStatusResponse
	r := request{op: "model_status", client: c.transports.Action, method: http.MethodPost, baseURL: c.endpoint.ControlURL, path: modelStatusPath, payload: model, result: &status}
	return &status, c.do(ctx, r)
}

// DownloadModel starts downloading the model in the background; follow it with [Client.CheckModelStatus].
// The ML node answers 409 while the model is downloading and 429 when its concurrent download limit is reached.
func (c *Client) DownloadModel(ctx context.Context, model Model) (*DownloadStartResponse, error) {
	var started DownloadStartResponse
	r := request{op: "model_download", client: c.transports.Action, method: http.MethodPost, baseURL: c.endpoint.ControlURL, path: modelDownloadPath, payload: model, result: &started}
	return &started, c.do(ctx, r)
}

// DeleteModel removes the model from the cache or cancels its download.
// A nil HfCommit removes every revision of the model.
func (c *Client) DeleteModel(ctx context.Context, model Model) (*DeleteResponse, error) {
	var deleted DeleteResponse
	r := request{op: "model_delete", client: c.transports.Action, method: http.MethodDelete, baseURL: c.endpoint.ControlURL, path: modelDeletePath, payload: model, result: &deleted}
	return &deleted, c.do(ctx, r)
}

// ListModels lists every model revision in the ML node's cache with its status.
func (c *Client) ListModels(ctx context.Context) (*ModelListResponse, error) {
	var list ModelListResponse
	r := c.probe("model_list", c.endpoint.ControlURL, modelListPath)
	r.result = &list
	return &list, c.do(ctx, r)
}

// GetDiskSpace reports the cache size and the free disk space of the ML node.
func (c *Client) GetDiskSpace(ctx context.Context) (*DiskSpaceInfo, error) {
	var space DiskSpaceInfo
	r := c.probe("disk_space", c.endpoint.ControlURL, modelSpacePath)
	r.result = &space
	return &space, c.do(ctx, r)
}
