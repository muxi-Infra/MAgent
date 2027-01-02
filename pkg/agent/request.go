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
	gen := defaults.Generation.Clone()
	gen.ThinkingLevel = s.thinking
	snapshot := RequestSnapshot{
		Model:      s.model,
		Generation: gen,
		Cache:      defaults.Cache,
	}
	if prepare := s.req.PrepareRequest; prepare != nil {
		// 快照已深拷贝，钩子就地修改 Model 内的映射/切片或 Generation 内的指针/映射
		// 也不会污染调用方的模型、默认值与后续请求。
		snapshot.Model = ai.CloneModel(s.model)
		snapshot, err = invoke(RunErrorHook, func() (RequestSnapshot, error) { return prepare(s.ctx, snapshot) })
		if err != nil {
			return modelRequest{}, err
		}
		if snapshot.Model == nil {
			return modelRequest{}, &RunError{Kind: RunErrorHook, Cause: errors.New("PrepareRequest returned a nil model")}
		}
	}
	// 默认密钥与默认请求头只用于初始模型的供应商和端点，不能随模型切换发送到其他目标。
	sameDestination := snapshot.Model.Provider == s.req.Model.Provider && snapshot.Model.BaseURL == s.req.Model.BaseURL
	var key string
	if sameDestination {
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
	transport := defaults.Transport.Clone()
	if !sameDestination {
		transport.Headers = nil
	}
	options := ai.StreamOptions{
		Ctx:        s.ctx,
		APIKey:     key,
		SessionID:  defaults.SessionID,
		Generation: snapshot.Generation,
		Cache:      snapshot.Cache,
		Transport:  transport,
		Hooks:      defaults.Hooks,
	}
	return modelRequest{model: snapshot.Model, context: rc, options: options}, nil
}
