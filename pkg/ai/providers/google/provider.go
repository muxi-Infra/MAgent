package google

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	"google.golang.org/genai"
)

// Option 配置 Google Gemini Provider / Translator 实例。
type Option func(*Translator)

// WithHTTPClient 注入自定义 HTTP 客户端，用于复用连接池、代理或测试注入。
func WithHTTPClient(client *http.Client) Option {
	return func(t *Translator) {
		t.httpClient = client
	}
}

// Translator 实现 Google Gemini Developer API（AI Studio）的 ai.Translator。
type Translator struct {
	httpClient *http.Client
}

// NewTranslator 创建 Google Gemini 协议转换器。
func NewTranslator(opts ...Option) *Translator {
	t := &Translator{}
	for _, opt := range opts {
		if opt != nil {
			opt(t)
		}
	}
	return t
}

// Stream 执行 Google Gemini 协议流式调用。
func (t *Translator) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return streamutil.RunStream(model, reqCtx, opts, func(ctx context.Context, emitter *streamutil.Emitter, resolvedOpts ai.StreamOptions) {
		t.runStream(ctx, emitter, model, reqCtx, resolvedOpts)
	})
}

// Provider 实现 Google Gemini 供应商的 ai.Provider，内部按 model.API 路由到 Translator。
type Provider struct {
	*streamutil.TranslatorProvider
}

// New 创建 Google Gemini Provider 实例。
func New(opts ...Option) *Provider {
	return &Provider{
		TranslatorProvider: streamutil.NewSingleAPIProvider("google", "Google", ai.APIGoogleGenAI, NewTranslator(opts...)),
	}
}

func (t *Translator) runStream(ctx context.Context, emitter *streamutil.Emitter, model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) {
	if model.API != "" && model.API != ai.APIGoogleGenAI {
		emitter.Fail(ctx, &ai.ModelsError{
			Code:    ai.ModelsErrorValidation,
			Message: fmt.Sprintf("google: unsupported API %q", model.API),
		}, ai.Usage{})
		return
	}

	client, err := genai.NewClient(ctx, t.buildClientConfig(model, opts, emitter.StatusTracker()))
	if err != nil {
		emitter.Fail(ctx, fmt.Errorf("google: init client: %w", err), ai.Usage{})
		return
	}

	contents, err := convertContents(reqCtx.Messages)
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	genCfg, err := buildGenerateConfig(model, reqCtx, opts)
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	var (
		usage     ai.Usage
		rawFinish string
		callSeq   int
	)

	for resp, streamErr := range client.Models.GenerateContentStream(ctx, string(model.ID), contents, genCfg) {
		if streamErr != nil {
			emitter.FailWithDetail(ctx, streamErr, googleErrorDetail(streamErr), usage)
			return
		}
		if resp == nil {
			continue
		}
		emitter.SetMeta(resp.ResponseID, resp.ModelVersion)
		if resp.UsageMetadata != nil {
			usage = mapUsage(resp.UsageMetadata)
		}
		if len(resp.Candidates) == 0 {
			continue
		}

		cand := resp.Candidates[0]
		if cand.FinishReason != "" {
			rawFinish = string(cand.FinishReason)
		}
		if cand.Content == nil {
			continue
		}

		for _, part := range cand.Content.Parts {
			if part == nil {
				continue
			}
			if part.Thought && part.Text != "" {
				var sig string
				if len(part.ThoughtSignature) > 0 {
					sig = base64.StdEncoding.EncodeToString(part.ThoughtSignature)
				}
				if !emitter.AppendThinking(part.Text, sig, false) {
					return
				}
				continue
			}
			if part.Text != "" {
				if !emitter.AppendText(part.Text) {
					return
				}
				continue
			}
			if part.FunctionCall != nil {
				callSeq++
				callID := part.FunctionCall.ID
				if callID == "" {
					callID = fmt.Sprintf("call_%d", callSeq)
				}
				argsBytes, marshalErr := json.Marshal(part.FunctionCall.Args)
				if marshalErr != nil {
					emitter.Fail(ctx, &ai.ModelsError{
						Code:    ai.ModelsErrorStream,
						Message: fmt.Sprintf("google: marshal function call args for %q: %v", part.FunctionCall.Name, marshalErr),
						Cause:   marshalErr,
					}, usage)
					return
				}
				var sig string
				if len(part.ThoughtSignature) > 0 {
					sig = base64.StdEncoding.EncodeToString(part.ThoughtSignature)
				}
				if !emitter.AddToolCall(callID, part.FunctionCall.Name, argsBytes, sig) {
					return
				}
			}
		}
	}

	if ctx.Err() != nil {
		emitter.Fail(ctx, ctx.Err(), usage)
		return
	}

	emitter.Done(mapFinishReason(rawFinish, emitter.HasToolCalls()), rawFinish, usage)
}

func (t *Translator) buildClientConfig(model *ai.Model, opts ai.StreamOptions, tracker *streamutil.StatusTracker) *genai.ClientConfig {
	headers := make(http.Header)
	for k, v := range streamutil.MergeHeaders(model, opts) {
		headers.Set(k, v)
	}

	return &genai.ClientConfig{
		APIKey:     streamutil.ResolveAPIKey(opts, "GEMINI_API_KEY", "GOOGLE_API_KEY"),
		Backend:    genai.BackendGeminiAPI,
		HTTPClient: streamutil.WrapHTTPClient(t.httpClient, opts, tracker),
		HTTPOptions: genai.HTTPOptions{
			BaseURL: strings.TrimRight(streamutil.ResolveBaseURL(model, opts, "GOOGLE_GEMINI_BASE_URL"), "/"),
			Headers: headers,
		},
	}
}

func buildGenerateConfig(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) (*genai.GenerateContentConfig, error) {
	cfg := &genai.GenerateContentConfig{}
	if sysText := reqCtx.System.FullText(); sysText != "" {
		cfg.SystemInstruction = genai.NewContentFromText(sysText, genai.RoleUser)
	}
	if opts.Generation.Temperature != nil {
		t := float32(*opts.Generation.Temperature)
		cfg.Temperature = &t
	}
	if opts.Generation.MaxTokens > 0 {
		cfg.MaxOutputTokens = int32(opts.Generation.MaxTokens)
	} else if model.MaxTokens > 0 {
		cfg.MaxOutputTokens = int32(model.MaxTokens)
	}

	if tc := buildThinkingConfig(opts.Generation.ThinkingLevel, opts.Generation.ThinkingBudgets); tc != nil {
		cfg.ThinkingConfig = tc
	}

	if len(reqCtx.System.Tools) > 0 {
		decls := make([]*genai.FunctionDeclaration, 0, len(reqCtx.System.Tools))
		for _, t := range reqCtx.System.Tools {
			schemaMap, err := streamutil.DecodeToolSchema("google", t)
			if err != nil {
				return nil, err
			}
			decls = append(decls, &genai.FunctionDeclaration{
				Name:                 t.Name,
				Description:          t.Description,
				ParametersJsonSchema: schemaMap,
			})
		}
		cfg.Tools = []*genai.Tool{{FunctionDeclarations: decls}}
	}

	params, err := streamutil.DecodeSamplingParams(model, opts)
	if err != nil {
		return nil, err
	}
	applySamplingParams(cfg, params)
	return cfg, nil
}

func buildThinkingConfig(level ai.ThinkingLevel, budgets map[ai.ThinkingLevel]int) *genai.ThinkingConfig {
	if level == "" {
		return nil
	}
	if level == ai.ThinkingOff {
		zero := int32(0)
		return &genai.ThinkingConfig{ThinkingBudget: &zero}
	}
	budget := int32(streamutil.ThinkingBudget(level, budgets))
	if budget <= 0 {
		return nil
	}
	return &genai.ThinkingConfig{IncludeThoughts: true, ThinkingBudget: &budget}
}

func applySamplingParams(cfg *genai.GenerateContentConfig, params map[string]any) {
	if len(params) == 0 {
		return
	}
	extraGenCfg := make(map[string]any)
	for k, v := range params {
		switch k {
		case "top_p", "topP":
			if f, ok := asFloat32(v); ok {
				cfg.TopP = &f
				continue
			}
		case "top_k", "topK":
			if f, ok := asFloat32(v); ok {
				cfg.TopK = &f
				continue
			}
		case "seed":
			if n, ok := asInt32(v); ok {
				cfg.Seed = &n
				continue
			}
		case "presence_penalty", "presencePenalty":
			if f, ok := asFloat32(v); ok {
				cfg.PresencePenalty = &f
				continue
			}
		case "frequency_penalty", "frequencyPenalty":
			if f, ok := asFloat32(v); ok {
				cfg.FrequencyPenalty = &f
				continue
			}
		}
		// 其余未硬编码的采样参数统一通过 ExtraBody["generationConfig"] 透传
		extraGenCfg[k] = v
	}
	if len(extraGenCfg) > 0 {
		if cfg.HTTPOptions == nil {
			cfg.HTTPOptions = &genai.HTTPOptions{}
		}
		if cfg.HTTPOptions.ExtraBody == nil {
			cfg.HTTPOptions.ExtraBody = make(map[string]any)
		}
		cfg.HTTPOptions.ExtraBody["generationConfig"] = extraGenCfg
	}
}

func asFloat32(v any) (float32, bool) {
	switch n := v.(type) {
	case float64:
		return float32(n), true
	case float32:
		return n, true
	case int:
		return float32(n), true
	case int64:
		return float32(n), true
	default:
		return 0, false
	}
}

func asInt32(v any) (int32, bool) {
	switch n := v.(type) {
	case int:
		return int32(n), true
	case int64:
		return int32(n), true
	case float64:
		return int32(n), true
	default:
		return 0, false
	}
}

func convertContents(msgs []ai.Message) ([]*genai.Content, error) {
	out := make([]*genai.Content, 0, len(msgs))
	for i := 0; i < len(msgs); i++ {
		switch m := msgs[i].(type) {
		case *ai.UserMessage:
			parts := make([]*genai.Part, 0, len(m.Content))
			for _, content := range m.Content {
				switch c := content.(type) {
				case ai.TextContent:
					if c.Text != "" {
						parts = append(parts, genai.NewPartFromText(c.Text))
					}
				case ai.ImageContent:
					parts = append(parts, genai.NewPartFromBytes(c.Data, c.MIMEType))
				}
			}
			if len(parts) > 0 {
				out = append(out, genai.NewContentFromParts(parts, genai.RoleUser))
			}

		case *ai.AssistantMessage:
			parts := make([]*genai.Part, 0, len(m.Content))
			for _, content := range m.Content {
				switch c := content.(type) {
				case ai.ThinkingContent:
					if c.Thinking != "" {
						p := genai.NewPartFromText(c.Thinking)
						p.Thought = true
						if c.Signature != "" {
							if sig, err := base64.StdEncoding.DecodeString(c.Signature); err == nil {
								p.ThoughtSignature = sig
							}
						}
						parts = append(parts, p)
					}
				case ai.TextContent:
					if c.Text != "" {
						parts = append(parts, genai.NewPartFromText(c.Text))
					}
				case ai.ToolCall:
					args := make(map[string]any)
					if len(c.Arguments) > 0 && json.Valid(c.Arguments) {
						_ = json.Unmarshal(c.Arguments, &args)
					}
					p := &genai.Part{
						FunctionCall: &genai.FunctionCall{
							ID:   c.ID,
							Name: c.Name,
							Args: args,
						},
					}
					if c.ThoughtSignature != "" {
						if sig, err := base64.StdEncoding.DecodeString(c.ThoughtSignature); err == nil {
							p.ThoughtSignature = sig
						}
					}
					parts = append(parts, p)
				}
			}
			if len(parts) > 0 {
				out = append(out, genai.NewContentFromParts(parts, genai.RoleModel))
			}

		case *ai.ToolResultMessage:
			var parts []*genai.Part
			for i < len(msgs) {
				tr, ok := msgs[i].(*ai.ToolResultMessage)
				if !ok {
					break
				}
				respMap := map[string]any{"result": streamutil.JoinTextContents(tr.Content)}
				if tr.IsError {
					respMap = map[string]any{"error": streamutil.JoinTextContents(tr.Content)}
				}
				parts = append(parts, &genai.Part{
					FunctionResponse: &genai.FunctionResponse{
						ID:       tr.ToolCallID,
						Name:     tr.ToolName,
						Response: respMap,
					},
				})
				i++
			}
			i--
			out = append(out, genai.NewContentFromParts(parts, genai.RoleUser))

		default:
			return nil, &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: fmt.Sprintf("google: unsupported message type %T", msgs[i]),
			}
		}
	}
	return out, nil
}

func mapUsage(m *genai.GenerateContentResponseUsageMetadata) ai.Usage {
	cached := int(m.CachedContentTokenCount)
	input := int(m.PromptTokenCount)
	if input >= cached {
		input -= cached
	}
	thoughts := int(m.ThoughtsTokenCount)
	output := int(m.CandidatesTokenCount) + thoughts
	var reasoning *int
	if m.ThoughtsTokenCount > 0 {
		reasoning = &thoughts
	}
	return ai.Usage{
		Input:     input,
		Output:    output,
		CacheRead: cached,
		Reasoning: reasoning,
		Total:     int(m.TotalTokenCount),
	}
}

func mapFinishReason(raw string, hasTools bool) ai.StopReason {
	switch genai.FinishReason(raw) {
	case genai.FinishReasonMaxTokens:
		return ai.StopReasonLength
	case genai.FinishReasonSafety,
		genai.FinishReasonRecitation,
		genai.FinishReasonBlocklist,
		genai.FinishReasonProhibitedContent,
		genai.FinishReasonMalformedFunctionCall:
		return ai.StopReasonError
	case genai.FinishReasonStop, "":
		if hasTools {
			return ai.StopReasonToolUse
		}
		return ai.StopReasonStop
	default:
		if hasTools {
			return ai.StopReasonToolUse
		}
		return ai.StopReasonStop
	}
}

// googleErrorDetail 从 Google GenAI SDK 返回的值类型或指针类型 APIError 提取结构化元数据。
func googleErrorDetail(err error) streamutil.ErrorDetail {
	var apiErr genai.APIError
	if errors.As(err, &apiErr) {
		return streamutil.ErrorDetail{
			StatusCode:   apiErr.Code,
			ProviderCode: apiErr.Status,
			Message:      apiErr.Message,
		}
	}
	var apiErrPtr *genai.APIError
	if errors.As(err, &apiErrPtr) && apiErrPtr != nil {
		return streamutil.ErrorDetail{
			StatusCode:   apiErrPtr.Code,
			ProviderCode: apiErrPtr.Status,
			Message:      apiErrPtr.Message,
		}
	}
	return streamutil.ErrorDetail{}
}
