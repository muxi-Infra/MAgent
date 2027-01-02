package streamutil

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// StatusTracker 记录最近一次 HTTP 响应状态码，供失败时生成结构化 ModelsError。
type StatusTracker struct {
	code atomic.Int32
}

// Set 记录 HTTP 状态码。
func (s *StatusTracker) Set(code int) {
	if s != nil {
		s.code.Store(int32(code))
	}
}

// Code 返回记录的 HTTP 状态码（未记录时为 0）。
func (s *StatusTracker) Code() int {
	if s == nil {
		return 0
	}
	return int(s.code.Load())
}

// WrapHTTPClient 为底层 HTTP 客户端注入身份头、载荷/响应/SSE 事件回调、状态追踪与传输级重试。
func WrapHTTPClient(base *http.Client, opts ai.StreamOptions, tracker *StatusTracker) *http.Client {
	transport := http.DefaultTransport
	var timeout time.Duration
	var checkRedirect func(req *http.Request, via []*http.Request) error
	if base != nil {
		if base.Transport != nil {
			transport = base.Transport
		}
		timeout = base.Timeout
		checkRedirect = base.CheckRedirect
	}

	maxRetries := 2
	if opts.Transport.MaxTransportRetries != nil {
		maxRetries = max(0, *opts.Transport.MaxTransportRetries)
	}
	maxDelay := 4000 * time.Millisecond
	if opts.Transport.MaxRetryDelayMs > 0 {
		maxDelay = time.Duration(opts.Transport.MaxRetryDelayMs) * time.Millisecond
	}

	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: checkRedirect,
		Transport: &observedTransport{
			next:       transport,
			opts:       opts,
			tracker:    tracker,
			maxRetries: maxRetries,
			maxDelay:   maxDelay,
		},
	}
}

type observedTransport struct {
	next       http.RoundTripper
	opts       ai.StreamOptions
	tracker    *StatusTracker
	maxRetries int
	maxDelay   time.Duration
}

func (t *observedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var bodyBytes []byte
	if req.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		if t.opts.Hooks.OnPayload != nil && json.Valid(bodyBytes) {
			t.opts.Hooks.OnPayload(json.RawMessage(bytes.Clone(bodyBytes)))
		}
	}

	for attempt := 0; ; attempt++ {
		cloned := req.Clone(req.Context())
		if t.opts.Transport.Identity.UserAgent != "" && cloned.Header.Get("User-Agent") == "" {
			cloned.Header.Set("User-Agent", t.opts.Transport.Identity.UserAgent)
		}
		for k, v := range t.opts.Transport.Identity.Attribution {
			if k != "" && v != "" && cloned.Header.Get(k) == "" {
				cloned.Header.Set(k, v)
			}
		}
		if bodyBytes != nil {
			cloned.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			cloned.ContentLength = int64(len(bodyBytes))
		}

		resp, err := t.next.RoundTrip(cloned)
		if resp != nil {
			t.tracker.Set(resp.StatusCode)
		}

		done := (err == nil && !isRetryableStatus(resp.StatusCode)) || isNonRetryableError(err) || attempt >= t.maxRetries || req.Context().Err() != nil
		if done {
			if err == nil && resp != nil {
				if obsErr := t.attachResponseObservers(resp); obsErr != nil {
					return nil, obsErr
				}
			}
			return resp, err
		}

		if resp != nil && resp.Body != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}

		delay := min(time.Duration(100<<attempt)*time.Millisecond, t.maxDelay)
		timer := time.NewTimer(delay)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
	}
}

func isNonRetryableError(err error) bool {
	if err == nil {
		return false
	}
	var marker interface{ Retryable() bool }
	return errors.As(err, &marker) && !marker.Retryable()
}

func (t *observedTransport) attachResponseObservers(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	if t.opts.Hooks.OnResponse == nil && t.opts.Hooks.OnProviderStreamEvent == nil {
		return nil
	}
	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if isSSE {
		resp.Body = newSSEObserver(resp.Body, t.opts.Hooks.OnProviderStreamEvent, t.opts.Hooks.OnResponse)
		return nil
	}
	if t.opts.Hooks.OnResponse == nil {
		return nil
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return &ai.ModelsError{
			Code:      ai.ModelsErrorStream,
			Message:   fmt.Sprintf("ai: read response body: %v", err),
			Cause:     err,
			Retryable: true,
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	if json.Valid(raw) {
		t.opts.Hooks.OnResponse(json.RawMessage(bytes.Clone(raw)))
	}
	return nil
}

type sseObserver struct {
	inner     io.ReadCloser
	pr        *io.PipeReader
	onEvent   func(json.RawMessage)
	onResp    func(json.RawMessage)
	lastEvent json.RawMessage
}

func newSSEObserver(body io.ReadCloser, onEvent, onResp func(json.RawMessage)) io.ReadCloser {
	pr, pw := io.Pipe()
	obs := &sseObserver{
		inner:   body,
		pr:      pr,
		onEvent: onEvent,
		onResp:  onResp,
	}
	go obs.pump(pw)
	return obs
}

func (s *sseObserver) pump(pw *io.PipeWriter) {
	reader := bufio.NewReader(s.inner)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			s.inspectLine(line)
			if _, writeErr := pw.Write(line); writeErr != nil {
				_ = pw.CloseWithError(writeErr)
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if s.onResp != nil {
					if len(s.lastEvent) > 0 {
						s.onResp(s.lastEvent)
					} else {
						s.onResp(json.RawMessage(`{}`))
					}
				}
				_ = pw.Close()
			} else {
				_ = pw.CloseWithError(err)
			}
			return
		}
	}
}

func (s *sseObserver) inspectLine(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if !bytes.HasPrefix(trimmed, []byte("data:")) {
		return
	}
	payload := bytes.TrimSpace(bytes.TrimPrefix(trimmed, []byte("data:")))
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) || !json.Valid(payload) {
		return
	}
	copied := json.RawMessage(bytes.Clone(payload))
	s.lastEvent = copied
	if s.onEvent != nil {
		s.onEvent(copied)
	}
}

func (s *sseObserver) Read(p []byte) (int, error) {
	return s.pr.Read(p)
}

func (s *sseObserver) Close() error {
	err1 := s.pr.Close()
	err2 := s.inner.Close()
	if err1 != nil {
		return err1
	}
	return err2
}
