package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// 本文件承载一次模型调用的上下文快照（RequestContext）与流选项（StreamOptions）

// SystemState 是当前请求的完整系统状态快照（导言 + 有序分段 + 当前运行时可用工具声明）。
type SystemState struct {
	Text     string          `json:"text"`
	Sections []PromptSection `json:"sections,omitempty"`
	Tools    []Tool          `json:"tools,omitempty"`
}

// FullText 按声明顺序将导言 Text 与非空 Sections 拼接为完整的系统提示词。
func (s SystemState) FullText() string {
	if len(s.Sections) == 0 {
		return s.Text
	}
	parts := make([]string, 0, 1+len(s.Sections))
	if t := strings.TrimSpace(s.Text); t != "" {
		parts = append(parts, s.Text)
	}
	for _, sec := range s.Sections {
		if strings.TrimSpace(sec.Text) != "" {
			parts = append(parts, sec.Text)
		}
	}
	return strings.Join(parts, "\n\n")
}

// RequestContext 是一次模型调用经过 ConvertToLlm 与 NormalizeContext 处理后真正发给 provider 的输入快照。
type RequestContext struct {
	System   SystemState `json:"system"`
	Messages []Message   `json:"messages"`
}

// ClientIdentity 描述调用方客户端身份，用于请求头与遥测归因。
type ClientIdentity struct {
	UserAgent   string            `json:"userAgent,omitempty"`
	Attribution map[string]string `json:"attribution,omitempty"`
}

// GenerationOptions 承载单次请求的推理与采样控制参数。
type GenerationOptions struct {
	ThinkingLevel   ThinkingLevel              `json:"thinkingLevel,omitempty"` // 仅被 Models.StreamSimple 消费；Models.Stream 会显式清空
	ThinkingBudgets map[ThinkingLevel]int      `json:"thinkingBudgets,omitempty"`
	Temperature     *float64                   `json:"temperature,omitempty"` // nil = 使用模型/provider 默认值
	MaxTokens       int                        `json:"maxTokens,omitempty"`   // 0 = 使用 Model.MaxTokens；Models.StreamSimple 下上限裁剪
	SamplingParams  map[string]json.RawMessage `json:"samplingParams,omitempty"`
}

// CacheOptions 承载提示缓存控制参数（后续扩展锚点）。
type CacheOptions struct {
	Retention CacheRetention `json:"retention,omitempty"`
}

// TransportOptions 承载传输模式、客户端身份、请求头、环境覆盖与传输重试策略。
type TransportOptions struct {
	Mode                Transport          `json:"mode,omitempty"` // 空 = TransportAuto
	Identity            ClientIdentity     `json:"identity,omitempty"`
	Headers             map[string]*string `json:"-"` // nil 值作为墓碑抑制同名默认请求头
	Env                 map[string]string  `json:"-"` // provider 级环境覆盖
	MaxRetryDelayMs     int                `json:"maxRetryDelayMs,omitempty"`
	MaxTransportRetries *int               `json:"maxTransportRetries,omitempty"` // nil = 默认 2；*0 = 不重试
}

// StreamHooks 承载单次请求的观测回调（禁止序列化）。
type StreamHooks struct {
	OnPayload             func(json.RawMessage) `json:"-"`
	OnResponse            func(json.RawMessage) `json:"-"`
	OnProviderStreamEvent func(json.RawMessage) `json:"-"`
}

// StreamOptions 是一次模型调用的唯一可选控制参数与回调入口。
type StreamOptions struct {
	Ctx        context.Context   `json:"-"` // nil = context.Background()
	APIKey     string            `json:"-"` // 空 = 由 Provider/Translator 按 APIKey > Transport.Env > SDK 默认解析
	SessionID  string            `json:"sessionId,omitempty"`
	Generation GenerationOptions `json:"generation,omitempty"`
	Cache      CacheOptions      `json:"cache,omitempty"`
	Transport  TransportOptions  `json:"transport,omitempty"`
	Hooks      StreamHooks       `json:"-"`
}

// DiagnosticCodeCacheRetentionDowngraded 标识缓存保留策略因模型能力或端点限制被安全降级。
const DiagnosticCodeCacheRetentionDowngraded = "cache_retention_downgraded"

// ValidCacheRetention 判断缓存保留策略取值是否合法（空串表示沿用默认）。
func ValidCacheRetention(r CacheRetention) bool {
	switch r {
	case "", CacheRetentionNone, CacheRetentionShort, CacheRetentionLong:
		return true
	default:
		return false
	}
}

// ResolveCacheRetention 按 model.PromptCache 能力解析生效的缓存保留策略，超限时安全降级并返回可见诊断。
// 双零 ModelPromptCache 视为未声明（未知）原样透传；仅声明长缓存时不会将 short 静默升级为更贵的 long。
func ResolveCacheRetention(model *Model, retention CacheRetention) (CacheRetention, *Diagnostic) {
	if model == nil || retention == "" || retention == CacheRetentionNone {
		return retention, nil
	}
	hasShort := model.PromptCache.Short > 0
	hasLong := model.PromptCache.Long > 0
	if !hasShort && !hasLong {
		return retention, nil
	}
	switch retention {
	case CacheRetentionLong:
		if hasLong {
			return CacheRetentionLong, nil
		}
		return CacheRetentionShort, &Diagnostic{
			Code: DiagnosticCodeCacheRetentionDowngraded,
			Message: fmt.Sprintf(
				"ai: model %q does not declare long prompt cache support; downgraded cache retention from %q to %q",
				model.ID, CacheRetentionLong, CacheRetentionShort,
			),
		}
	case CacheRetentionShort:
		if hasShort {
			return CacheRetentionShort, nil
		}
		return CacheRetentionNone, &Diagnostic{
			Code: DiagnosticCodeCacheRetentionDowngraded,
			Message: fmt.Sprintf(
				"ai: model %q does not declare short prompt cache support; downgraded cache retention from %q to %q",
				model.ID, CacheRetentionShort, CacheRetentionNone,
			),
		}
	default:
		return retention, nil
	}
}

// ValidateStreamRequest 校验单次模型调用的基础参数合法性与 JSON 结构。
// 校验失败统一返回 *ModelsError{Code: ModelsErrorValidation, Retryable: false}。
func ValidateStreamRequest(model *Model, reqCtx RequestContext, opts StreamOptions) error {
	if model == nil {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: model is nil",
		}
	}
	switch opts.Transport.Mode {
	case "", TransportAuto, TransportSSE:
	default:
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: fmt.Sprintf("ai: unsupported transport %q", opts.Transport.Mode),
		}
	}
	if !ValidCacheRetention(opts.Cache.Retention) {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: fmt.Sprintf("ai: invalid cache retention %q", opts.Cache.Retention),
		}
	}
	if model.PromptCache.Short < 0 || model.PromptCache.Long < 0 {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: model promptCache duration must be non-negative",
		}
	}
	if !isStandardThinkingLevel(opts.Generation.ThinkingLevel) && !isMappedThinkingTarget(model, opts.Generation.ThinkingLevel) {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: fmt.Sprintf("ai: invalid thinking level %q", opts.Generation.ThinkingLevel),
		}
	}
	if opts.Generation.MaxTokens < 0 {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: maxTokens must be non-negative",
		}
	}
	if opts.Transport.MaxRetryDelayMs < 0 {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: maxRetryDelayMs must be non-negative",
		}
	}
	if opts.Transport.MaxTransportRetries != nil && *opts.Transport.MaxTransportRetries < 0 {
		return &ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: maxTransportRetries must be non-negative",
		}
	}
	for k, raw := range model.SamplingParams {
		if _, overridden := opts.Generation.SamplingParams[k]; overridden {
			continue
		}
		if !json.Valid(raw) {
			return &ModelsError{
				Code:    ModelsErrorValidation,
				Message: fmt.Sprintf("ai: invalid model sampling_param %q", k),
			}
		}
	}
	for k, raw := range opts.Generation.SamplingParams {
		if !json.Valid(raw) {
			return &ModelsError{
				Code:    ModelsErrorValidation,
				Message: fmt.Sprintf("ai: invalid sampling_param %q", k),
			}
		}
	}
	for _, tool := range reqCtx.System.Tools {
		if len(tool.Parameters) == 0 {
			continue
		}
		trimmed := bytes.TrimSpace(tool.Parameters)
		if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
			return &ModelsError{
				Code:    ModelsErrorValidation,
				Message: fmt.Sprintf("ai: invalid tool schema for %q: parameters must be a JSON object", tool.Name),
			}
		}
	}
	return nil
}

func isStandardThinkingLevel(level ThinkingLevel) bool {
	switch level {
	case "", ThinkingOff, ThinkingMinimal, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh, ThinkingMax:
		return true
	default:
		return false
	}
}

// isMappedThinkingTarget 判断 level 是否命中模型 ThinkingLevelMap 中声明的非空目标字符串，
// 用于允许 Models.StreamSimple 映射后的供应商自定义档位通过协议层校验。
func isMappedThinkingTarget(model *Model, level ThinkingLevel) bool {
	if model == nil || level == "" {
		return false
	}
	for _, mapped := range model.ThinkingLevelMap {
		if mapped != nil && *mapped != "" && ThinkingLevel(*mapped) == level {
			return true
		}
	}
	return false
}

// NormalizeContext 对系统状态与消息列表做防御性拷贝与契约规范化，
// 过滤掉 UserMessage / ToolResultMessage 中非 TextContent / ImageContent 的内容块。
func NormalizeContext(system SystemState, messages []Message) RequestContext {
	sys := SystemState{
		Text: system.Text,
	}
	if len(system.Sections) > 0 {
		sys.Sections = append([]PromptSection(nil), system.Sections...)
	}
	if len(system.Tools) > 0 {
		sys.Tools = append([]Tool(nil), system.Tools...)
	}

	out := make([]Message, 0, len(messages))
	for _, m := range messages {
		if m == nil {
			continue
		}
		switch msg := m.(type) {
		case *UserMessage:
			out = append(out, &UserMessage{
				Content:   filterUserOrToolContent(msg.Content),
				Timestamp: msg.Timestamp,
			})
		case *ToolResultMessage:
			out = append(out, &ToolResultMessage{
				ToolCallID: msg.ToolCallID,
				ToolName:   msg.ToolName,
				Content:    filterUserOrToolContent(msg.Content),
				Details:    msg.Details,
				Usage:      msg.Usage,
				IsError:    msg.IsError,
				Timestamp:  msg.Timestamp,
				Duration:   msg.Duration,
			})
		case *AssistantMessage:
			out = append(out, msg)
		}
	}

	return RequestContext{
		System:   sys,
		Messages: out,
	}
}

func filterUserOrToolContent(in []Content) []Content {
	if len(in) == 0 {
		return nil
	}
	out := make([]Content, 0, len(in))
	for _, c := range in {
		switch c.(type) {
		case TextContent, ImageContent:
			out = append(out, c)
		}
	}
	return out
}

// EstimateTokens 估算消息列表的本地 token 占用。
// 文本按 Schema 文档 §4.4 的规则估算：ASCII 4 字符/token，非 ASCII 1.5 字符/token；
// 每条消息加固定开销，图片按固定 token 估算，避免 base64 长度把结果放大。
func EstimateTokens(messages []Message) int {
	total := 0
	for _, m := range messages {
		switch v := m.(type) {
		case *UserMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateContent(v.Content)
		case *AssistantMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateContent(v.Content)
		case *ToolResultMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateString(v.ToolName) + estimateContent(v.Content)
		}
	}
	return total
}

func estimateContent(blocks []Content) int {
	total := 0
	for _, b := range blocks {
		switch v := b.(type) {
		case TextContent:
			total += estimateString(v.Text)
		case ThinkingContent:
			total += estimateString(v.Thinking)
		case ImageContent:
			total += 85
		case ToolCall:
			total += 8 + estimateString(v.Name) + estimateString(string(v.Arguments))
		}
	}
	return total
}

func estimateString(s string) int {
	ascii, nonASCII := 0, 0
	for _, r := range s {
		if r < 0x80 {
			ascii++
		} else {
			nonASCII++
		}
	}
	// 与 Schema 文档 §4.4 一致：ASCII 4 字符/token，非 ASCII 1.5 字符/token。
	return (ascii+3)/4 + (nonASCII*2+2)/3
}
