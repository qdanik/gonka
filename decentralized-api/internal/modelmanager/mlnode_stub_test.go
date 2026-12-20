package modelmanager

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"decentralized-api/mlnodelink/mlnodeapi"
)

var errStubNotImplemented = errors.New("stub: endpoint not implemented")

type modelNodeStub struct {
	mutex sync.Mutex

	CachedModels      map[string]mlnodeapi.ModelListItem
	DownloadingModels map[string]*mlnodeapi.DownloadProgress
	GPUDevices        []mlnodeapi.GPUDevice

	CheckModelStatusError error
	GetGPUDevicesError    error
	FailFirstModelCheck   bool

	CheckModelStatusCalled int
	DownloadModelCalled    int
	LastModelStatusCheck   *mlnodeapi.Model
	LastModelDownload      *mlnodeapi.Model
}

func newModelNodeStub() *modelNodeStub {
	return &modelNodeStub{
		CachedModels:      map[string]mlnodeapi.ModelListItem{},
		DownloadingModels: map[string]*mlnodeapi.DownloadProgress{},
	}
}

func (s *modelNodeStub) transports() *mlnodeapi.Transports {
	client := &http.Client{Transport: s}
	return &mlnodeapi.Transports{Probe: client, Action: client}
}

func modelKey(model mlnodeapi.Model) string {
	commit := "latest"
	if model.HfCommit != nil {
		commit = *model.HfCommit
	}
	return model.HfRepo + ":" + commit
}

func (s *modelNodeStub) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var model mlnodeapi.Model
	if req.Body != nil {
		raw, _ := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &model); err != nil {
				return nil, err
			}
		}
	}

	switch {
	case strings.HasSuffix(req.URL.Path, "/api/v1/models/status"):
		s.CheckModelStatusCalled++
		s.LastModelStatusCheck = &model
		if s.FailFirstModelCheck && s.CheckModelStatusCalled == 1 {
			return nil, errors.New("network error")
		}
		if s.CheckModelStatusError != nil {
			return stubFailure(s.CheckModelStatusError)
		}
		response := mlnodeapi.ModelStatusResponse{Model: model, Status: mlnodeapi.ModelStatusNotFound}
		if item, ok := s.CachedModels[modelKey(model)]; ok {
			response.Status = item.Status
		}
		if progress, ok := s.DownloadingModels[modelKey(model)]; ok {
			response.Status = mlnodeapi.ModelStatusDownloading
			response.Progress = progress
		}
		return stubJSON(response)
	case strings.HasSuffix(req.URL.Path, "/api/v1/models/download"):
		s.DownloadModelCalled++
		s.LastModelDownload = &model
		return stubJSON(mlnodeapi.DownloadStartResponse{Status: mlnodeapi.ModelStatusDownloading, Model: model})
	case strings.HasSuffix(req.URL.Path, "/api/v1/gpu/devices"):
		if s.GetGPUDevicesError != nil {
			return stubFailure(s.GetGPUDevicesError)
		}
		return stubJSON(mlnodeapi.GPUDevicesResponse{Devices: s.GPUDevices, Count: len(s.GPUDevices)})
	}
	return stubReply(http.StatusNotFound, nil), nil
}

func stubFailure(err error) (*http.Response, error) {
	if errors.Is(err, errStubNotImplemented) {
		return stubReply(http.StatusNotFound, nil), nil
	}
	return nil, err
}

func stubJSON(body any) (*http.Response, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return stubReply(http.StatusOK, raw), nil
}

func stubReply(status int, body []byte) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
}
