package ai_test

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type stubProvider struct {
	id       ai.ProviderID
	streamFn func(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream
	lastOpts ai.StreamOptions
}

func (s *stubProvider) ID() ai.ProviderID { return s.id }
func (s *stubProvider) Name() string      { return string(s.id) }
func (s *stubProvider) Stream(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	s.lastOpts = opts
	return s.streamFn(model, ctx, opts)
}

type defaultsStubProvider struct {
	stubProvider
	baseURL string
	headers map[string]string
	models  []*ai.Model
}

func (s *defaultsStubProvider) BaseURL() string            { return s.baseURL }
func (s *defaultsStubProvider) Headers() map[string]string { return s.headers }
func (s *defaultsStubProvider) ChatModels() []*ai.Model    { return s.models }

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
	p := &defaultsStubProvider{
		stubProvider: stubProvider{
			id: "openai",
			streamFn: func(model *ai.Model, ctx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
				return s
			},
		},
		headers: map[string]string{"X-Provider": "1", "X-Drop": "default"},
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
		Generation: ai.GenerationOptions{
			ThinkingLevel: ai.ThinkingXHigh,
		},
		Transport: ai.TransportOptions{
			Headers: map[string]*string{
				"X-Drop":     nil,
				"X-Provider": &optProvider,
			},
		},
	})
	if _, err := s.Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p.lastOpts.Generation.MaxTokens != 4096 {
		t.Errorf("MaxTokens = %d, want 4096", p.lastOpts.Generation.MaxTokens)
	}
	if p.lastOpts.Generation.ThinkingLevel != ai.ThinkingHigh {
		t.Errorf("ThinkingLevel = %q, want high (clamped down from unsupported xhigh)", p.lastOpts.Generation.ThinkingLevel)
	}
	if ptr, exists := p.lastOpts.Transport.Headers["X-Drop"]; !exists || ptr != nil {
		t.Errorf("X-Drop should preserve nil tombstone in opts.Transport.Headers, got exists=%v ptr=%v", exists, ptr)
	}
	if v := p.lastOpts.Transport.Headers["X-Provider"]; v == nil || *v != "opt" {
		t.Errorf("X-Provider should prefer opts over model over provider, got %v", v)
	}
	if v := p.lastOpts.Transport.Headers["X-Model"]; v == nil || *v != "m" {
		t.Errorf("X-Model should come from model headers, got %v", v)
	}
}

func TestModelsProviderBaseURLFallback(t *testing.T) {
	var gotBaseURL string
	p := &defaultsStubProvider{
		stubProvider: stubProvider{
			id: "openai",
			streamFn: func(model *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
				gotBaseURL = model.BaseURL
				s, sink := ai.NewAssistantMessageEventStream()
				sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
				return s
			},
		},
		baseURL: "https://provider.example.com/v1",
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
			gotThinking = opts.Generation.ThinkingLevel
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

	if _, err := models.Stream(mdl, ai.RequestContext{}, ai.StreamOptions{
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingHigh},
	}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotThinking != "" {
		t.Errorf("Models.Stream should not consume ThinkingLevel, got %q", gotThinking)
	}

	mapped := "medium"
	mdl.ThinkingLevelMap = map[ai.ThinkingLevel]*string{ai.ThinkingHigh: &mapped}
	if _, err := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
		Generation: ai.GenerationOptions{
			ThinkingLevel: ai.ThinkingHigh,
			MaxTokens:     99999,
		},
	}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotThinking != ai.ThinkingMedium {
		t.Errorf("Models.StreamSimple mapped ThinkingLevel = %q, want medium", gotThinking)
	}
	if p.lastOpts.Generation.MaxTokens != 2048 {
		t.Errorf("MaxTokens should clamp to 2048, got %d", p.lastOpts.Generation.MaxTokens)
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

func TestValidateStreamRequest(t *testing.T) {
	baseModel := &ai.Model{
		BaseModel: ai.BaseModel{ID: "m1", Provider: "p1", API: ai.APIOpenAICompletions},
		MaxTokens: 4096,
	}
	negRetry := -1
	zeroRetry := 0

	cases := []struct {
		name    string
		model   *ai.Model
		reqCtx  ai.RequestContext
		opts    ai.StreamOptions
		wantErr bool
	}{
		{
			name:  "zero options valid",
			model: baseModel,
		},
		{
			name:  "all valid enums and json",
			model: baseModel,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{
					Tools: []ai.Tool{{Name: "ping", Parameters: json.RawMessage(`{"type":"object"}`)}},
				},
			},
			opts: ai.StreamOptions{
				Generation: ai.GenerationOptions{
					ThinkingLevel:  ai.ThinkingHigh,
					MaxTokens:      512,
					SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.9`)},
				},
				Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
				Transport: ai.TransportOptions{
					Mode:                ai.TransportSSE,
					MaxRetryDelayMs:     1000,
					MaxTransportRetries: &zeroRetry,
				},
			},
		},
		{
			name:    "nil model",
			model:   nil,
			wantErr: true,
		},
		{
			name:  "unsupported transport websocket",
			model: baseModel,
			opts: ai.StreamOptions{
				Transport: ai.TransportOptions{Mode: ai.TransportWebSocket},
			},
			wantErr: true,
		},
		{
			name:  "invalid cache retention",
			model: baseModel,
			opts: ai.StreamOptions{
				Cache: ai.CacheOptions{Retention: ai.CacheRetention("forever")},
			},
			wantErr: true,
		},
		{
			name: "negative model promptCache short",
			model: &ai.Model{
				BaseModel:   baseModel.BaseModel,
				PromptCache: ai.ModelPromptCache{Short: -time.Second},
			},
			wantErr: true,
		},
		{
			name: "negative model promptCache long",
			model: &ai.Model{
				BaseModel:   baseModel.BaseModel,
				PromptCache: ai.ModelPromptCache{Long: -time.Minute},
			},
			wantErr: true,
		},
		{
			name:  "invalid thinking level",
			model: baseModel,
			opts: ai.StreamOptions{
				Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingLevel("ultra")},
			},
			wantErr: true,
		},
		{
			name:  "negative max tokens",
			model: baseModel,
			opts: ai.StreamOptions{
				Generation: ai.GenerationOptions{MaxTokens: -1},
			},
			wantErr: true,
		},
		{
			name:  "negative max retry delay",
			model: baseModel,
			opts: ai.StreamOptions{
				Transport: ai.TransportOptions{MaxRetryDelayMs: -1},
			},
			wantErr: true,
		},
		{
			name:  "negative max transport retries",
			model: baseModel,
			opts: ai.StreamOptions{
				Transport: ai.TransportOptions{MaxTransportRetries: &negRetry},
			},
			wantErr: true,
		},
		{
			name:  "invalid request sampling param json",
			model: baseModel,
			opts: ai.StreamOptions{
				Generation: ai.GenerationOptions{
					SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`{bad`)},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid model sampling param json",
			model: &ai.Model{
				BaseModel:      baseModel.BaseModel,
				SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`{bad`)},
			},
			wantErr: true,
		},
		{
			name: "invalid model sampling param overridden by valid request param",
			model: &ai.Model{
				BaseModel:      baseModel.BaseModel,
				SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`{bad`)},
			},
			opts: ai.StreamOptions{
				Generation: ai.GenerationOptions{
					SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.8`)},
				},
			},
			wantErr: false,
		},
		{
			name:  "invalid tool schema json",
			model: baseModel,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{
					Tools: []ai.Tool{{Name: "broken", Parameters: json.RawMessage(`{bad`)}},
				},
			},
			wantErr: true,
		},
		{
			name:  "non-object tool schema json",
			model: baseModel,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{
					Tools: []ai.Tool{{Name: "arr", Parameters: json.RawMessage(`[1,2]`)}},
				},
			},
			wantErr: true,
		},
		{
			name:  "null tool schema json",
			model: baseModel,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{
					Tools: []ai.Tool{{Name: "niljson", Parameters: json.RawMessage(`null`)}},
				},
			},
			wantErr: true,
		},
		{
			name:  "whitespace only tool schema json",
			model: baseModel,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{
					Tools: []ai.Tool{{Name: "blank", Parameters: json.RawMessage(`   `)}},
				},
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ai.ValidateStreamRequest(tc.model, tc.reqCtx, tc.opts)
			if tc.wantErr {
				var me *ai.ModelsError
				if !errors.As(err, &me) || me.Code != ai.ModelsErrorValidation || me.Retryable {
					t.Fatalf("err = %v, want non-retryable ModelsErrorValidation", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestModelsValidationErrorStreamEmitsPartialAndDiagnostics(t *testing.T) {
	called := false
	p := &stubProvider{
		id: "custom",
		streamFn: func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
			called = true
			s, sink := ai.NewAssistantMessageEventStream()
			sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop})
			return s
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{ID: "m1", Provider: "custom", API: ai.APIOpenAICompletions},
	}

	partial, err := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
		Transport: ai.TransportOptions{Mode: ai.TransportWebSocket},
	}).Result()
	if called {
		t.Fatal("provider.Stream should not be invoked when validation fails")
	}
	var me *ai.ModelsError
	if !errors.As(err, &me) || me.Code != ai.ModelsErrorValidation || me.Retryable {
		t.Fatalf("err = %v, want non-retryable ModelsErrorValidation", err)
	}
	if partial == nil {
		t.Fatal("expected non-nil Partial on validation failure")
	}
	if partial.StopReason != ai.StopReasonError || partial.Model != mdl.ID || partial.Provider != mdl.Provider || partial.API != mdl.API {
		t.Fatalf("unexpected Partial metadata: %+v", partial)
	}
	if len(partial.Diagnostics) != 1 || partial.Diagnostics[0].Code != string(ai.ModelsErrorValidation) {
		t.Fatalf("unexpected Diagnostics: %+v", partial.Diagnostics)
	}

	// nil model 也应返回带 Diagnostics 的 Partial 而不 panic
	nilPartial, nilErr := models.StreamSimple(nil, ai.RequestContext{}, ai.StreamOptions{}).Result()
	if !errors.As(nilErr, &me) || me.Code != ai.ModelsErrorValidation {
		t.Fatalf("nil model err = %v, want ModelsErrorValidation", nilErr)
	}
	if nilPartial == nil || nilPartial.StopReason != ai.StopReasonError || len(nilPartial.Diagnostics) != 1 {
		t.Fatalf("nil model Partial = %+v, want error partial with diagnostics", nilPartial)
	}
}

func TestModelsStreamSimpleDegradesThinkingWhenNonReasoning(t *testing.T) {
	var gotThinking ai.ThinkingLevel
	p := &stubProvider{
		id: "custom",
		streamFn: func(model *ai.Model, _ ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			gotThinking = opts.Generation.ThinkingLevel
			s, sink := ai.NewAssistantMessageEventStream()
			sink.Done(&ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonStop})
			return s
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{ID: "non-reasoning", Provider: "custom"},
		Reasoning: false,
	}
	if _, err := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingHigh},
	}).Result(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotThinking != ai.ThinkingOff {
		t.Fatalf("ThinkingLevel = %q, want off for non-reasoning model", gotThinking)
	}

	// Models.Stream 不消费 ThinkingLevel，即使传入任意值也先清空再透传
	if _, err := models.Stream(mdl, ai.RequestContext{}, ai.StreamOptions{
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingLevel("ignored")},
	}).Result(); err != nil {
		t.Fatalf("Models.Stream unexpected error: %v", err)
	}
	if gotThinking != "" {
		t.Fatalf("Models.Stream ThinkingLevel = %q, want empty", gotThinking)
	}

	// 未实现 ModelCatalogProvider 的 Provider 返回 nil 静态目录
	if got := models.ChatModels("custom"); len(got) != 0 {
		t.Fatalf("ChatModels = %+v, want empty", got)
	}
}

func TestValidAndResolveCacheRetention(t *testing.T) {
	validCases := []struct {
		r    ai.CacheRetention
		want bool
	}{
		{"", true},
		{ai.CacheRetentionNone, true},
		{ai.CacheRetentionShort, true},
		{ai.CacheRetentionLong, true},
		{ai.CacheRetention("medium"), false},
		{ai.CacheRetention("forever"), false},
	}
	for _, tc := range validCases {
		if got := ai.ValidCacheRetention(tc.r); got != tc.want {
			t.Errorf("ValidCacheRetention(%q) = %v, want %v", tc.r, got, tc.want)
		}
	}

	resolveCases := []struct {
		name          string
		promptCache   ai.ModelPromptCache
		retention     ai.CacheRetention
		wantRetention ai.CacheRetention
		wantDiag      bool
	}{
		{
			name:          "zero promptCache passes through long",
			promptCache:   ai.ModelPromptCache{},
			retention:     ai.CacheRetentionLong,
			wantRetention: ai.CacheRetentionLong,
			wantDiag:      false,
		},
		{
			name:          "zero promptCache passes through short",
			promptCache:   ai.ModelPromptCache{},
			retention:     ai.CacheRetentionShort,
			wantRetention: ai.CacheRetentionShort,
			wantDiag:      false,
		},
		{
			name:          "short only keeps short",
			promptCache:   ai.ModelPromptCache{Short: 5 * time.Minute},
			retention:     ai.CacheRetentionShort,
			wantRetention: ai.CacheRetentionShort,
			wantDiag:      false,
		},
		{
			name:          "short only downgrades long to short",
			promptCache:   ai.ModelPromptCache{Short: 5 * time.Minute},
			retention:     ai.CacheRetentionLong,
			wantRetention: ai.CacheRetentionShort,
			wantDiag:      true,
		},
		{
			name:          "long only keeps long",
			promptCache:   ai.ModelPromptCache{Long: time.Hour},
			retention:     ai.CacheRetentionLong,
			wantRetention: ai.CacheRetentionLong,
			wantDiag:      false,
		},
		{
			name:          "long only downgrades short to none without upgrading",
			promptCache:   ai.ModelPromptCache{Long: time.Hour},
			retention:     ai.CacheRetentionShort,
			wantRetention: ai.CacheRetentionNone,
			wantDiag:      true,
		},
		{
			name:          "both declared keeps short and long",
			promptCache:   ai.ModelPromptCache{Short: 5 * time.Minute, Long: time.Hour},
			retention:     ai.CacheRetentionLong,
			wantRetention: ai.CacheRetentionLong,
			wantDiag:      false,
		},
		{
			name:          "none and empty never downgrade",
			promptCache:   ai.ModelPromptCache{Short: 5 * time.Minute},
			retention:     ai.CacheRetentionNone,
			wantRetention: ai.CacheRetentionNone,
			wantDiag:      false,
		},
	}

	for _, tc := range resolveCases {
		t.Run(tc.name, func(t *testing.T) {
			mdl := &ai.Model{
				BaseModel:   ai.BaseModel{ID: "m1"},
				PromptCache: tc.promptCache,
			}
			got, diag := ai.ResolveCacheRetention(mdl, tc.retention)
			if got != tc.wantRetention {
				t.Fatalf("ResolveCacheRetention() retention = %q, want %q", got, tc.wantRetention)
			}
			if tc.wantDiag {
				if diag == nil || diag.Code != ai.DiagnosticCodeCacheRetentionDowngraded || diag.Overflow || diag.Message == "" {
					t.Fatalf("ResolveCacheRetention() diag = %+v, want non-overflow %q diagnostic", diag, ai.DiagnosticCodeCacheRetentionDowngraded)
				}
				// 幂等性：对降级结果再次解析不再产生诊断
				again, diagAgain := ai.ResolveCacheRetention(mdl, got)
				if again != got || diagAgain != nil {
					t.Fatalf("second ResolveCacheRetention(%q) = (%q, %+v), want (%q, nil)", got, again, diagAgain, got)
				}
			} else if diag != nil {
				t.Fatalf("ResolveCacheRetention() unexpected diag: %+v", diag)
			}
		})
	}
}

func TestModelsStreamCacheDowngradeDiagnosticsAndCancel(t *testing.T) {
	t.Run("StreamSimple and Stream downgrade and attach diagnostic on Done", func(t *testing.T) {
		var seenRetentions []ai.CacheRetention
		p := &stubProvider{
			id: "custom",
			streamFn: func(model *ai.Model, _ ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				seenRetentions = append(seenRetentions, opts.Cache.Retention)
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					partial := &ai.AssistantMessage{Model: model.ID, StopReason: ai.StopReasonPending}
					sink.Send(ai.StreamStartEvent{Partial: partial})
					sink.Send(ai.TextStartEvent{Index: 0})
					sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "ok"})
					sink.Send(ai.TextEndEvent{Index: 0, Content: "ok"})
					partial.Content = []ai.Content{ai.TextContent{Text: "ok"}}
					partial.StopReason = ai.StopReasonStop
					sink.Done(partial)
				}()
				return s
			},
		}
		models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
		mdl := &ai.Model{
			BaseModel:   ai.BaseModel{ID: "short-only", Provider: "custom"},
			PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
		}

		for _, call := range []func() *ai.AssistantMessageEventStream{
			func() *ai.AssistantMessageEventStream {
				return models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
					Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
				})
			},
			func() *ai.AssistantMessageEventStream {
				return models.Stream(mdl, ai.RequestContext{}, ai.StreamOptions{
					Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
				})
			},
		} {
			msg, err := call().Result()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if msg == nil || len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
				t.Fatalf("Diagnostics = %+v, want 1 %q diagnostic", msg.Diagnostics, ai.DiagnosticCodeCacheRetentionDowngraded)
			}
		}
		if len(seenRetentions) != 2 || seenRetentions[0] != ai.CacheRetentionShort || seenRetentions[1] != ai.CacheRetentionShort {
			t.Fatalf("seenRetentions = %+v, want [short short]", seenRetentions)
		}
	})

	t.Run("downgrade diagnostic preserved before provider error diagnostic on Fail", func(t *testing.T) {
		p := &stubProvider{
			id: "custom",
			streamFn: func(model *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					partial := &ai.AssistantMessage{
						Model:      model.ID,
						StopReason: ai.StopReasonError,
						Diagnostics: []ai.Diagnostic{{
							Code:    string(ai.ModelsErrorProvider),
							Message: "upstream failed",
						}},
					}
					sink.Fail(partial, &ai.ModelsError{Code: ai.ModelsErrorProvider, Message: "upstream failed"})
				}()
				return s
			},
		}
		models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
		mdl := &ai.Model{
			BaseModel:   ai.BaseModel{ID: "short-only", Provider: "custom"},
			PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
		}
		partial, err := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
			Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}).Result()
		if err == nil || partial == nil {
			t.Fatalf("expected error partial, got partial=%+v err=%v", partial, err)
		}
		if len(partial.Diagnostics) != 2 ||
			partial.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded ||
			partial.Diagnostics[1].Code != string(ai.ModelsErrorProvider) {
			t.Fatalf("Diagnostics = %+v, want [downgraded, provider]", partial.Diagnostics)
		}
	})

	t.Run("closing wrapped stream propagates cancellation to upstream provider stream", func(t *testing.T) {
		upstreamClosed := make(chan struct{})
		p := &stubProvider{
			id: "custom",
			streamFn: func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					defer sink.Close()
					<-s.Closed()
					close(upstreamClosed)
				}()
				return s
			},
		}
		models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
		mdl := &ai.Model{
			BaseModel:   ai.BaseModel{ID: "short-only", Provider: "custom"},
			PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
		}
		stream := models.StreamSimple(mdl, ai.RequestContext{}, ai.StreamOptions{
			Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
		})
		stream.Close()
		select {
		case <-upstreamClosed:
		case <-time.After(2 * time.Second):
			t.Fatal("closing wrapped stream did not close upstream provider stream")
		}
	})
}
