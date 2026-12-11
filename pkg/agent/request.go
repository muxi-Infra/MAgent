package agent

import (
	"errors"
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
		Temperature:    defaults.Temperature,
		MaxTokens:      defaults.MaxTokens,
		CacheRetention: defaults.CacheRetention,
		SamplingParams: defaults.SamplingParams,
	}
	if prepare := s.req.PrepareRequest; prepare != nil {
		// 钩子拿到的是浅拷贝快照：可以整体替换字段，但不得就地修改 Model 内的映射/切片、
		// Temperature 指向的值或 SamplingParams，否则会污染调用方的模型与后续请求。
		model := *s.model
		snapshot.Model = &model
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
	}
	return modelRequest{model: snapshot.Model, context: rc, options: options}, nil
}
