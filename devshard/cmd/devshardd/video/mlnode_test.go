package video

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing/iotest"
	"time"
)

type mlNode struct {
	createTime      time.Duration
	createErrors    []error
	createStatuses  []int
	createBody      string
	downloadStatus  int
	brokenDownloads int
	downloadTime    time.Duration
	onCreate        func()

	mu        sync.Mutex
	form      map[string][]string
	endpoints []string
	downloads []string
}

func (m *mlNode) RoundTrip(request *http.Request) (*http.Response, error) {
	if err := request.Context().Err(); err != nil {
		return nil, err
	}
	if request.Method == http.MethodPost && request.URL.Path == committedPath {
		return m.create(request)
	}
	return m.download(request)
}

func (m *mlNode) create(request *http.Request) (*http.Response, error) {
	if err := request.ParseMultipartForm(maxRecordSize); err != nil {
		return nil, err
	}
	m.mu.Lock()
	attempt := len(m.endpoints)
	m.endpoints = append(m.endpoints, "http://"+request.URL.Host)
	m.form = request.MultipartForm.Value
	m.mu.Unlock()
	if m.onCreate != nil {
		m.onCreate()
	}
	select {
	case <-request.Context().Done():
		return nil, request.Context().Err()
	case <-time.After(m.createTime):
	}
	if attempt < len(m.createErrors) && m.createErrors[attempt] != nil {
		return nil, m.createErrors[attempt]
	}
	recorder := httptest.NewRecorder()
	if attempt < len(m.createStatuses) {
		recorder.WriteHeader(m.createStatuses[attempt])
	}
	_, _ = io.WriteString(recorder, m.createBody)
	return recorder.Result(), nil
}

func (m *mlNode) download(request *http.Request) (*http.Response, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.downloads = append(m.downloads, request.Method+" "+request.URL.String())
	if m.downloadStatus != 0 {
		return &http.Response{StatusCode: m.downloadStatus, Body: http.NoBody}, nil
	}
	if len(m.downloads) <= m.brokenDownloads {
		broken := io.MultiReader(strings.NewReader(movie[:3]), iotest.ErrReader(io.ErrUnexpectedEOF))
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(broken)}, nil
	}
	slow := &slowReader{delay: m.downloadTime, content: strings.NewReader(movie)}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(slow)}, nil
}

type slowReader struct {
	delay   time.Duration
	content io.Reader
}

func (s *slowReader) Read(destination []byte) (int, error) {
	time.Sleep(s.delay)
	s.delay = 0
	return s.content.Read(destination)
}

func finishingNode() *mlNode {
	return &mlNode{createBody: madeAnswer(madeCat)}
}

func madeAnswer(request string) string {
	return `{"id":"c0de","request":` + request + `,"commitment":{"id":"c0de","root":"beef"},"seconds":186.2}`
}

func (m *mlNode) creates() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.endpoints
}
