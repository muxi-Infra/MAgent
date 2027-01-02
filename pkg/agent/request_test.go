package agent

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestRequestAndNextTurnHooks(t *testing.T) {
	req := requestFor(t)
	history, replaced, extra := WrapMessage(ai.NewUserText("h")), WrapMessage(ai.NewUserText("r")), WrapMessage(ai.NewUserText("e"))
	final := assistant(ai.StopReasonStop)
	req.Messages = []AgentMessage{history}
	req.System = ai.SystemState{Text: "initial"}
	req.ThinkingLevel = ai.ThinkingLow
	req.Tools = []Tool{&testTool{name: "original"}}
	temp := 0.5
	retries := 3
	var callbacks int
	callback := func(json.RawMessage) { callbacks++ }
	req.StreamDefaults = StreamDefaults{
		APIKey:    "fallback",
		SessionID: "session",
		Generation: ai.GenerationOptions{
			ThinkingLevel:   ai.ThinkingMax, // 不得覆盖 RunRequest.ThinkingLevel
			ThinkingBudgets: map[ai.ThinkingLevel]int{ai.ThinkingHigh: 100},
			Temperature:     &temp,
			MaxTokens:       100,
			SamplingParams:  map[string]json.RawMessage{"top_p": json.RawMessage("1")},
		},
		Cache: ai.CacheOptions{Retention: ai.CacheRetentionShort},
		Transport: ai.TransportOptions{
			Mode:                ai.TransportSSE,
			Identity:            ai.ClientIdentity{UserAgent: "client"},
			MaxTransportRetries: &retries,
			MaxRetryDelayMs:     123,
		},
		Hooks: ai.StreamHooks{
			OnPayload:             callback,
			OnResponse:            callback,
			OnProviderStreamEvent: callback,
		},
	}
	index := 0
	var order []string
	req.TransformContext = func(_ context.Context, m []AgentMessage) ([]AgentMessage, error) {
		order = append(order, "transform")
		return m, nil
	}
	convert := req.ConvertToLlm
	req.ConvertToLlm = func(m []AgentMessage) []ai.Message { order = append(order, "convert"); return convert(m) }
	req.PrepareRequest = func(_ context.Context, s RequestSnapshot) (RequestSnapshot, error) {
		order = append(order, "request")
		if index == 0 {
			// 首轮思考档位必须来自 RunRequest.ThinkingLevel，不被 StreamDefaults.Generation.ThinkingLevel 覆盖。
			equal(t, s.Generation.ThinkingLevel, ai.ThinkingLow)
			s.Model.ID = "once"
			s.Model.Provider = "once"
			s.Generation.ThinkingLevel = ai.ThinkingMax
			once := 0.9
			s.Generation.Temperature = &once
			s.Generation.MaxTokens = 7
			s.Cache.Retention = ai.CacheRetentionLong
			s.Generation.SamplingParams = map[string]json.RawMessage{"top_p": json.RawMessage("0")}
		}
		return s, nil
	}
	req.GetAPIKey = func(_ context.Context, p ai.ProviderID) (string, error) {
		order = append(order, "key")
		if index == 0 {
			equal(t, p, ai.ProviderID("once"))
			return "override", nil
		}
		equal(t, p, ai.ProviderID("next"))
		return "", nil
	}
	req.FinishTurn = func(_ context.Context, turn TurnSnapshot) (TurnDecision, error) {
		order = append(order, "finish")
		equal(t, turn.TurnIndex, index-1)
		equal(t, turn.Message, final)
		if index == 4 {
			return TurnDecision{Action: TurnActionEnd}, nil
		}
		return TurnDecision{Action: TurnActionContinue}, nil
	}
	high := ai.ThinkingHigh
	req.PrepareNextTurn = func(_ context.Context, turn TurnSnapshot) (NextTurnSnapshot, error) {
		order = append(order, "next")
		switch turn.TurnIndex {
		case 0:
			return NextTurnSnapshot{
				Context: &AgentContext{System: ai.SystemState{Text: "new", Tools: []ai.Tool{{Name: "stale"}}},
					Messages: []AgentMessage{replaced}, Tools: []Tool{&testTool{name: "new"}}},
				Model: &ai.Model{BaseModel: ai.BaseModel{ID: "next", Provider: "next"}}, ThinkingLevel: &high, Messages: []AgentMessage{extra}}, nil
		case 1:
			return NextTurnSnapshot{Context: &AgentContext{System: ai.SystemState{Text: "reset"}}}, nil
		case 2:
			return NextTurnSnapshot{Context: &AgentContext{Messages: []AgentMessage{}, Tools: []Tool{}}}, nil
		default:
			t.Fatal("next hook after end")
			return NextTurnSnapshot{}, nil
		}
	}
	ctx := t.Context()
	req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
		order = append(order, "model")
		if o.Ctx != ctx || o.Transport.Headers != nil || o.Transport.Env != nil {
			t.Fatalf("unexpected options %+v", o)
		}
		equal(t, o.SessionID, "session")
		equal(t, o.Generation.ThinkingBudgets, req.StreamDefaults.Generation.ThinkingBudgets)
		equal(t, o.Transport.Identity, req.StreamDefaults.Transport.Identity)
		equal(t, o.Transport.Mode, ai.TransportSSE)
		equal(t, *o.Transport.MaxTransportRetries, 3)
		equal(t, o.Transport.MaxRetryDelayMs, 123)
		o.Hooks.OnPayload(nil)
		o.Hooks.OnResponse(nil)
		o.Hooks.OnProviderStreamEvent(nil)
		if index == 0 {
			equal(t, m.ID, ai.ModelID("once"))
			equal(t, o.APIKey, "override")
			equal(t, *o.Generation.Temperature, 0.9)
			equal(t, o.Generation.MaxTokens, 7)
			equal(t, o.Cache.Retention, ai.CacheRetentionLong)
			equal(t, o.Generation.ThinkingLevel, ai.ThinkingMax)
			equal(t, string(o.Generation.SamplingParams["top_p"]), "0")
		} else {
			equal(t, m.ID, ai.ModelID("next"))
			equal(t, o.APIKey, "")
			equal(t, *o.Generation.Temperature, 0.5)
			equal(t, o.Generation.MaxTokens, 100)
			equal(t, o.Cache.Retention, ai.CacheRetentionShort)
			equal(t, o.Generation.ThinkingLevel, high)
			equal(t, string(o.Generation.SamplingParams["top_p"]), "1")
		}
		// PrepareNextTurn 传入的 System（new / reset）不生效，单次 Run 内 System 保持初始值。
		systems := []string{"initial", "initial", "initial", "initial"}
		names := [][]string{{"original"}, {"new"}, {"new"}, nil}
		histories := [][]ai.Message{{standardMessage(history)}, {standardMessage(replaced), standardMessage(extra)}, {standardMessage(replaced), standardMessage(extra), final}, {}}
		equal(t, c.System.Text, systems[index])
		equal(t, c.Messages, histories[index])
		var tools []string
		for _, d := range c.System.Tools {
			tools = append(tools, d.Name)
		}
		equal(t, tools, names[index])
		index++
		return eventStream(ai.StreamDoneEvent{Message: final})
	}
	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		if _, ok := e.(TurnEnd); ok {
			order = append(order, "end")
		}
		return nil
	}
	req.PollSteering = func() []AgentMessage { order = append(order, "poll"); return nil }
	req.PollFollowUp = func() []AgentMessage { t.Fatal("unexpected follow up"); return nil }
	result, _, err := recordedRun(t, ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"poll"}
	for i := range 4 {
		want = append(want, "transform", "convert", "request", "key", "model", "finish", "end")
		if i < 3 {
			want = append(want, "poll", "next", "poll")
		}
	}
	equal(t, order, want)
	equal(t, callbacks, 12)
	equal(t, req.Model.ID, ai.ModelID("base"))
	equal(t, temp, 0.5)
	equal(t, result.AddedMessages, []AgentMessage{WrapMessage(final), extra, WrapMessage(final), WrapMessage(final), WrapMessage(final)})
}

func TestPrepareRequestIsolation(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop), assistant(ai.StopReasonStop))
	level := "low"
	req.Model = &ai.Model{
		BaseModel:        ai.BaseModel{Headers: map[string]string{"h": "v"}, Input: []ai.Modality{ai.ModalityText}, Cost: ai.ModelCost{Tiers: []ai.ModelCostTier{{Input: 1}}}},
		ThinkingLevelMap: map[ai.ThinkingLevel]*string{ai.ThinkingLow: &level},
		SamplingParams:   map[string]json.RawMessage{"a": json.RawMessage(`1`)},
	}
	want := &ai.Model{
		BaseModel:        ai.BaseModel{Headers: map[string]string{"h": "v"}, Input: []ai.Modality{ai.ModalityText}, Cost: ai.ModelCost{Tiers: []ai.ModelCostTier{{Input: 1}}}},
		ThinkingLevelMap: map[ai.ThinkingLevel]*string{ai.ThinkingLow: &level},
		SamplingParams:   map[string]json.RawMessage{"a": json.RawMessage(`1`)},
	}
	temp := 0.5
	req.StreamDefaults.Generation.Temperature = &temp
	req.StreamDefaults.Generation.ThinkingBudgets = map[ai.ThinkingLevel]int{ai.ThinkingLow: 1024}
	req.StreamDefaults.Generation.SamplingParams = map[string]json.RawMessage{"top_p": json.RawMessage(`1`)}
	turns := 0
	req.PrepareRequest = func(_ context.Context, s RequestSnapshot) (RequestSnapshot, error) {
		if turns > 0 {
			// 上一轮钩子的就地修改不能泄漏到后续请求。
			equal(t, s.Model, want)
			equal(t, *s.Generation.Temperature, 0.5)
			equal(t, s.Generation.ThinkingBudgets[ai.ThinkingLow], 1024)
			equal(t, string(s.Generation.SamplingParams["top_p"]), "1")
			return s, nil
		}
		turns++
		*s.Generation.Temperature = 9
		s.Generation.ThinkingBudgets[ai.ThinkingLow] = 9999
		s.Generation.SamplingParams["top_p"][0] = '9'
		s.Model.Headers["h"] = "changed"
		s.Model.Input[0] = ai.ModalityImage
		s.Model.Cost.Tiers[0].Input = 9
		*s.Model.ThinkingLevelMap[ai.ThinkingLow] = "changed"
		s.Model.SamplingParams["a"][0] = '9'
		return s, nil
	}
	req.FinishTurn = func(_ context.Context, turn TurnSnapshot) (TurnDecision, error) {
		if turn.TurnIndex == 0 {
			return TurnDecision{Action: TurnActionContinue}, nil
		}
		return TurnDecision{}, nil
	}
	if _, err := Run(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	equal(t, turns, 1)
	equal(t, req.Model, want)
	equal(t, level, "low")
	equal(t, temp, 0.5)
	equal(t, req.StreamDefaults.Generation.ThinkingBudgets[ai.ThinkingLow], 1024)
	equal(t, string(req.StreamDefaults.Generation.SamplingParams["top_p"]), "1")
}

func TestDefaultAPIKeyScope(t *testing.T) {
	for _, tc := range []struct {
		name        string
		provider    ai.ProviderID
		baseURL     string
		wantKey     string
		wantHeaders bool
	}{
		{"same destination", "provider", "https://original.example", "default-key", true},
		{"different provider", "other", "https://original.example", "", false},
		{"different endpoint", "provider", "https://other.example", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := requestFor(t)
			req.Model.BaseURL = "https://original.example"
			req.StreamDefaults.APIKey = "default-key"
			authHeader := "Bearer secret-a"
			req.StreamDefaults.Transport.Headers = map[string]*string{
				"Authorization": &authHeader,
				"X-Drop":        nil,
			}
			req.PrepareRequest = func(_ context.Context, s RequestSnapshot) (RequestSnapshot, error) {
				s.Model.ID = "another-model"
				s.Model.Provider = tc.provider
				s.Model.BaseURL = tc.baseURL
				return s, nil
			}
			req.StreamFn = func(_ *ai.Model, _ ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				equal(t, opts.APIKey, tc.wantKey)
				if tc.wantHeaders {
					if v := opts.Transport.Headers["Authorization"]; v == nil || *v != authHeader {
						t.Fatalf("same destination should keep Authorization header, got %+v", opts.Transport.Headers)
					}
					if ptr, exists := opts.Transport.Headers["X-Drop"]; !exists || ptr != nil {
						t.Fatalf("same destination should keep X-Drop nil tombstone, got exists=%v ptr=%v", exists, ptr)
					}
				} else if opts.Transport.Headers != nil {
					t.Fatalf("switched destination must clear StreamDefaults.Transport.Headers, got %+v", opts.Transport.Headers)
				}
				return eventStream(ai.StreamDoneEvent{Message: assistant(ai.StopReasonStop)})
			}
			if _, err := Run(t.Context(), req); err != nil {
				t.Fatal(err)
			}
		})
	}
}
