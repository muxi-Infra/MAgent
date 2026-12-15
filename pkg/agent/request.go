package agent

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type modelRequest struct {
	model   *ai.Model
	context ai.RequestContext
	options ai.StreamOptions
}

func (s *runState) buildRequest() (modelRequest, error) {
	rc, err := invoke(RunErrorTransform, func() (ai.RequestContext, error) {
		messages := slices.Clone(s.current.Messages)
		if f := s.req.TransformContext; f != nil {
			var err error
			messages, err = f(s.ctx, messages)
			if err != nil {
				return ai.RequestContext{}, err
			}
		}
		llm := s.req.ConvertToLlm(messages)
		system := s.current.System
		system.Sections = slices.Clone(system.Sections)
		system.Tools = make([]ai.Tool, 0, len(s.current.Tools))
		for _, tool := range s.current.Tools {
			system.Tools = append(system.Tools, tool.Declaration())
		}
		return ai.NormalizeContext(system, llm), nil
	})
	if err != nil {
		return modelRequest{}, err
	}
	defaults := s.req.StreamDefaults
	snapshot := RequestSnapshot{
		Model:          s.model,
		ThinkingLevel:  s.thinking,
		Temperature:    cloneValue(defaults.Temperature),
		MaxTokens:      defaults.MaxTokens,
		CacheRetention: defaults.CacheRetention,
		SamplingParams: cloneRawMap(defaults.SamplingParams),
	}
	if prepare := s.req.PrepareRequest; prepare != nil {
		// 快照已深拷贝，钩子就地修改 Model 内的映射/切片、Temperature 指向的值或 SamplingParams
		// 也不会污染调用方的模型、默认值与后续请求。
		snapshot.Model = cloneModel(s.model)
		snapshot, err = invoke(RunErrorHook, func() (RequestSnapshot, error) { return prepare(s.ctx, snapshot) })
		if err != nil {
			return modelRequest{}, err
		}
		if snapshot.Model == nil {
			return modelRequest{}, &RunError{Kind: RunErrorHook, Cause: errors.New("PrepareRequest returned a nil model")}
		}
	}
	// 默认密钥只用于初始模型的供应商和端点，不能随模型切换发送到其他目标。
	var key string
	if snapshot.Model.Provider == s.req.Model.Provider && snapshot.Model.BaseURL == s.req.Model.BaseURL {
		key = defaults.APIKey
	}
	if get := s.req.GetAPIKey; get != nil {
		override, err := invoke(RunErrorAuth, func() (string, error) { return get(s.ctx, snapshot.Model.Provider) })
		if err != nil {
			return modelRequest{}, err
		}
		if override != "" {
			key = override
		}
	}
	options := ai.StreamOptions{
		Ctx:                   s.ctx,
		APIKey:                key,
		SessionID:             defaults.SessionID,
		Identity:              defaults.Identity,
		ThinkingBudgets:       defaults.ThinkingBudgets,
		Transport:             defaults.Transport,
		MaxRetryDelayMs:       defaults.MaxRetryDelayMs,
		MaxTransportRetries:   defaults.MaxTransportRetries,
		OnPayload:             defaults.OnPayload,
		OnResponse:            defaults.OnResponse,
		OnProviderStreamEvent: defaults.OnProviderStreamEvent,
		ThinkingLevel:         snapshot.ThinkingLevel,
		Temperature:           snapshot.Temperature,
		MaxTokens:             snapshot.MaxTokens,
		CacheRetention:        snapshot.CacheRetention,
		SamplingParams:        snapshot.SamplingParams,
		Env:                   maps.Clone(defaults.Env),
	}
	return modelRequest{model: snapshot.Model, context: rc, options: options}, nil
}

func cloneValue(v *float64) *float64 {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

func cloneRawMap(m map[string]json.RawMessage) map[string]json.RawMessage {
	if m == nil {
		return nil
	}
	out := make(map[string]json.RawMessage, len(m))
	for k, v := range m {
		out[k] = slices.Clone(v)
	}
	return out
}

// cloneModel 深拷贝模型内的映射、切片与指针。
func cloneModel(m *ai.Model) *ai.Model {
	c := *m
	c.Headers = maps.Clone(m.Headers)
	c.Input = slices.Clone(m.Input)
	c.Cost.Tiers = slices.Clone(m.Cost.Tiers)
	if m.ThinkingLevelMap != nil {
		c.ThinkingLevelMap = make(map[ai.ThinkingLevel]*string, len(m.ThinkingLevelMap))
		for k, v := range m.ThinkingLevelMap {
			c.ThinkingLevelMap[k] = v
			if v != nil {
				level := *v
				c.ThinkingLevelMap[k] = &level
			}
		}
	}
	c.SamplingParams = cloneRawMap(m.SamplingParams)
	return &c
}
