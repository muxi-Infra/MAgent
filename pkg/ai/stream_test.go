package ai_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type stubProvider struct {
	id       ai.ProviderID
	baseURL  string
	models   []*ai.Model
	headers  map[string]string
	streamFn func(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream
	lastOpts ai.StreamOptions
}

func (s *stubProvider) ID() ai.ProviderID          { return s.id }
func (s *stubProvider) Name() string               { return string(s.id) }
func (s *stubProvider) BaseURL() string            { return s.baseURL }
func (s *stubProvider) Headers() map[string]string { return s.headers }
func (s *stubProvider) ChatModels() []*ai.Model    { return s.models }
func (s *stubProvider) Stream(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	s.lastOpts = opts
	return s.streamFn(model, ctx, opts)
}
func (s *stubProvider) StreamSimple(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	s.lastOpts = opts
	return s.streamFn(model, ctx, opts)
}

func TestStreamResultReturnsDoneMessage(t *testing.T) {
	want := &ai.AssistantMessage{Model: "deepseek-chat", StopReason: ai.StopReasonStop}
	s, sink := ai.NewAssistantMessageEventStream()
	go func() {
		defer sink.Close()
		sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "hi"})
		sink.Done(want)
	}()

	got, err := s.Result()
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if got != want {
		t.Fatalf("返回消息 = %v，期望 %v", got, want)
	}
}

func TestStreamErrorsWhenClosedWithoutDoneMessage(t *testing.T) {
	s, sink := ai.NewAssistantMessageEventStream()
	go func() {
		defer sink.Close()
		sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "half"})
	}()

	got, err := s.Result()
	if !errors.Is(err, ai.ErrIncompleteStream) {
		t.Fatalf("缺少 StreamDoneEvent 时应返回 ErrIncompleteStream，实际: %v", err)
	}
	if got != nil {
		t.Errorf("未产生 Partial 时应返回 nil 消息，实际: %v", got)
	}
}

func TestStreamPreservesPartialOnFail(t *testing.T) {
	wantPartial := &ai.AssistantMessage{Model: "deepseek-chat", StopReason: ai.StopReasonError}
	wantErr := &ai.ModelsError{Code: ai.ModelsErrorStream, Message: "network reset", Retryable: true}

	s, sink := ai.NewAssistantMessageEventStream()
	go func() {
		defer sink.Close()
		sink.Fail(wantPartial, wantErr)
	}()

	got, err := s.Result()
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v，期望 %v", err, wantErr)
	}
	if got != wantPartial {
		t.Fatalf("partial = %v，期望 %v", got, wantPartial)
	}
}

func TestModelsStreamSimpleClampsAndMergesHeaders(t *testing.T) {
	p := &stubProvider{
		id:      "openai",
		headers: map[string]string{"X-Provider": "1", "X-Drop": "default"},
		streamFn: func(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
			return s
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})

	mdl := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "gpt-5",
			Provider: "openai",
			Headers:  map[string]string{"X-Provider": "model", "X-Model": "m"},
		},
		MaxTokens: 4096,
		Reasoning: true,
		ThinkingLevelMap: map[ai.ThinkingLevel]*string{
			ai.ThinkingXHigh: nil, // 明确不支持
		},
	}

	optProvider := "opt"
	s := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
		ThinkingLevel: ai.ThinkingXHigh,
		Headers: map[string]*string{
			"X-Drop":     nil,
			"X-Provider": &optProvider,
		},
	})
	if _, err := s.Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p.lastOpts.MaxTokens != 4096 {
		t.Errorf("MaxTokens = %d, want 4096", p.lastOpts.MaxTokens)
	}
	if p.lastOpts.ThinkingLevel != ai.ThinkingHigh {
		t.Errorf("ThinkingLevel = %q, want high (clamped down from unsupported xhigh)", p.lastOpts.ThinkingLevel)
	}
	if ptr, exists := p.lastOpts.Headers["X-Drop"]; !exists || ptr != nil {
		t.Errorf("X-Drop should preserve nil tombstone in opts.Headers, got exists=%v ptr=%v", exists, ptr)
	}
	if v := p.lastOpts.Headers["X-Provider"]; v == nil || *v != "opt" {
		t.Errorf("X-Provider should prefer opts over model over provider, got %v", v)
	}
	if v := p.lastOpts.Headers["X-Model"]; v == nil || *v != "m" {
		t.Errorf("X-Model should come from model headers, got %v", v)
	}
}

func TestModelsProviderBaseURLFallback(t *testing.T) {
	var gotBaseURL string
	p := &stubProvider{
		id:      "openai",
		baseURL: "https://provider.example.com/v1",
		streamFn: func(model *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
			gotBaseURL = model.BaseURL
			s, sink := ai.NewAssistantMessageEventStream()
			sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
			return s
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", Provider: "openai"}}
	if _, err := models.Stream(mdl, ai.RequestContext{}, ai.StreamOptions{}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotBaseURL != "https://provider.example.com/v1" {
		t.Fatalf("BaseURL = %q, want provider fallback", gotBaseURL)
	}
}

func TestModelsStreamClearsThinkingAndMapsLevels(t *testing.T) {
	var gotThinking ai.ThinkingLevel
	p := &stubProvider{
		id: "custom",
		streamFn: func(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			gotThinking = opts.ThinkingLevel
			s, sink := ai.NewAssistantMessageEventStream()
			sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
			return s
		},
	}
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{p},
	})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{ID: "gpt-5", Provider: "custom", API: ai.APIOpenAICompletions},
		MaxTokens: 2048,
		Reasoning: true,
	}

	if _, err := models.Stream(mdl, ai.RequestContext{}, ai.StreamOptions{ThinkingLevel: ai.ThinkingHigh}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotThinking != "" {
		t.Errorf("Models.Stream should not consume ThinkingLevel, got %q", gotThinking)
	}

	mapped := "medium"
	mdl.ThinkingLevelMap = map[ai.ThinkingLevel]*string{ai.ThinkingHigh: &mapped}
	if _, err := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
		ThinkingLevel: ai.ThinkingHigh,
		MaxTokens:     99999,
	}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotThinking != ai.ThinkingMedium {
		t.Errorf("Models.StreamSimple mapped ThinkingLevel = %q, want medium", gotThinking)
	}
	if p.lastOpts.MaxTokens != 2048 {
		t.Errorf("MaxTokens should clamp to 2048, got %d", p.lastOpts.MaxTokens)
	}
}

func TestSystemStateFullText(t *testing.T) {
	sys := ai.SystemState{
		Text: "intro",
		Sections: []ai.PromptSection{
			{Name: "rules", Text: "follow rules"},
			{Name: "empty", Text: "   "},
			{Name: "skills", Text: "use skills"},
		},
	}
	want := "intro\n\nfollow rules\n\nuse skills"
	if got := sys.FullText(); got != want {
		t.Fatalf("FullText() = %q, want %q", got, want)
	}
}

func TestSinkSendAfterCloseDoesNotMutateResult(t *testing.T) {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Close()

	if sink.Send(ai.StreamDoneEvent{Message: &ai.AssistantMessage{Model: "late"}}) {
		t.Fatal("Send after Close returned true")
	}

	msg, err := s.Result()
	if msg != nil {
		t.Fatalf("result message = %v, want nil", msg)
	}
	if !errors.Is(err, ai.ErrIncompleteStream) {
		t.Fatalf("result error = %v, want ErrIncompleteStream", err)
	}
}

func TestSinkCloseConcurrentWithSendDoesNotPanic(t *testing.T) {
	for i := 0; i < 200; i++ {
		s, sink := ai.NewAssistantMessageEventStream()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if !sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "x"}) {
					return
				}
			}
		}()
		go func() {
			sink.Close()
		}()

		_, _ = s.Result()
		wg.Wait()
	}
}

func TestNextDrainsBufferedEventsAfterClose(t *testing.T) {
	s, sink := ai.NewAssistantMessageEventStream()
	if !sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "a"}) {
		t.Fatal("first send failed")
	}
	if !sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "b"}) {
		t.Fatal("second send failed")
	}
	sink.Close()

	for _, want := range []string{"a", "b"} {
		ev, ok := s.Next()
		if !ok {
			t.Fatalf("Next() returned false, want %q", want)
		}
		delta, ok := ev.(ai.TextDeltaEvent)
		if !ok || delta.Delta != want {
			t.Fatalf("Next() = %#v, want delta %q", ev, want)
		}
	}
	if ev, ok := s.Next(); ok {
		t.Fatalf("Next() = %#v, want closed", ev)
	}
}

func TestSinkCloseUnblocksBlockedSendWithoutDeadlock(t *testing.T) {
	s, sink := ai.NewAssistantMessageEventStream()
	// 填满缓冲区（容量 64）使后续 Send 阻塞
	for i := 0; i < 64; i++ {
		if !sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "x"}) {
			t.Fatalf("send %d failed unexpectedly", i)
		}
	}

	sendDone := make(chan bool, 1)
	go func() {
		sendDone <- sink.Send(ai.StreamDoneEvent{Message: &ai.AssistantMessage{Model: "late"}})
	}()

	// 留出极短时间让 Send 进入阻塞分支，再调用 Close 验证不会死锁
	time.Sleep(10 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		sink.Close()
		close(closeDone)
	}()

	select {
	case ok := <-sendDone:
		if ok {
			t.Fatal("blocked Send after Close returned true")
		}
	case <-time.After(time.Second):
		t.Fatal("Send deadlocked on Close")
	}

	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close deadlocked waiting on blocked Send")
	}

	msg, err := s.Result()
	if msg != nil || !errors.Is(err, ai.ErrIncompleteStream) {
		t.Fatalf("Result() = (%v, %v), want (nil, ErrIncompleteStream)", msg, err)
	}
}
