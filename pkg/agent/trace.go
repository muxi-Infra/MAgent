package agent

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	// TraceCaptureOff disables content capture (only latency/status/model/token metadata).
	TraceCaptureOff = "off"
	// TraceCaptureMetadataOnly aliases TraceCaptureOff for readability.
	TraceCaptureMetadataOnly = "metadata_only"
	// TraceCaptureRedacted captures clipped, safe text/JSON previews (default).
	TraceCaptureRedacted = "redacted"
	// TraceCaptureFull captures up to MaxAttributeBytes without redaction.
	TraceCaptureFull = "full"

	defaultTraceMaxAttributeBytes = 32768
)

// TraceConfig controls SDK-level OpenTelemetry content capture and truncation limits.
type TraceConfig struct {
	ContentCapture    string
	MaxAttributeBytes int
}

func agentTracer() trace.Tracer {
	return otel.Tracer("github.com/muxi-Infra/MAgent/pkg/agent")
}

// ShouldCaptureContent 返回当前配置是否应采集 prompt/completion/tool 载荷及最大字节限制。
func (cfg TraceConfig) ShouldCaptureContent() (bool, int) {
	capture, _, limit := cfg.capturePolicy()
	return capture, limit
}

func (cfg TraceConfig) capturePolicy() (capture bool, fullHistory bool, maxBytes int) {
	mode := strings.ToLower(strings.TrimSpace(cfg.ContentCapture))
	switch mode {
	case TraceCaptureOff, TraceCaptureMetadataOnly:
		return false, false, 0
	default:
		limit := cfg.MaxAttributeBytes
		if limit <= 0 {
			limit = defaultTraceMaxAttributeBytes
		}
		return true, mode == TraceCaptureFull, limit
	}
}

// ClipTraceText safely truncates s to at most maxBytes valid UTF-8 bytes and strips invalid UTF-8 sequences.
func ClipTraceText(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	if maxBytes > 0 && len(s) > maxBytes {
		const suffix = "...(truncated)"
		if maxBytes <= len(suffix) {
			cut := maxBytes
			for cut > 0 && !utf8.RuneStart(s[cut]) {
				cut--
			}
			return s[:cut]
		}
		cut := maxBytes - len(suffix)
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		return s[:cut] + suffix
	}
	return s
}

func extractOffloadRef(text string) string {
	const prefix = `[offloaded: ref="`
	if !strings.HasPrefix(text, prefix) {
		return ""
	}
	rest := text[len(prefix):]
	idx := strings.IndexByte(rest, '"')
	if idx <= 0 {
		return ""
	}
	return rest[:idx]
}

func toolSpanType(toolName string) string {
	lower := strings.ToLower(toolName)
	if strings.Contains(lower, "search") || strings.Contains(lower, "retriev") {
		return "retriever"
	}
	return "tool"
}

type traceToolFunction struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type traceToolDef struct {
	Type     string            `json:"type"`
	Function traceToolFunction `json:"function"`
}

type traceToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments,omitempty"`
}

type traceToolCall struct {
	ID       string                `json:"id,omitempty"`
	Type     string                `json:"type"`
	Function traceToolCallFunction `json:"function"`
}

type traceMessage struct {
	Role      string          `json:"role"`
	Name      string          `json:"name,omitempty"`
	Content   string          `json:"content"`
	ToolCalls []traceToolCall `json:"tool_calls,omitempty"`
}

type traceModelInput struct {
	Messages []traceMessage `json:"messages"`
	Tools    []traceToolDef `json:"tools,omitempty"`
}

func summarizeChatInput(aiCtx ai.RequestContext, maxBytes int, fullHistory bool) string {
	if maxBytes <= 0 {
		maxBytes = defaultTraceMaxAttributeBytes
	}
	sysText := strings.TrimSpace(aiCtx.System.FullText())
	// 非 full 模式下仅保留最近 6 条消息以控制单次 Span 体积。
	msgs := aiCtx.Messages
	start := 0
	if !fullHistory && len(msgs) > 6 {
		start = len(msgs) - 6
	}
	tail := msgs[start:]

	sysBudget := max(maxBytes/2, 4096)
	if len(tail) == 0 {
		sysBudget = maxBytes
	}
	remaining := max(maxBytes-min(len(sysText), sysBudget)-1024, 2048)
	perMsgBudget := max(remaining/max(len(tail), 1), 512)

	messages := make([]traceMessage, 0, len(tail)+1)
	if sysText != "" {
		messages = append(messages, traceMessage{
			Role:    "system",
			Content: ClipTraceText(sysText, sysBudget),
		})
	}
	for _, m := range tail {
		switch v := m.(type) {
		case *ai.UserMessage:
			if v != nil {
				messages = append(messages, traceMessage{
					Role:    "user",
					Content: ClipTraceText(extractContentText(v.Content), perMsgBudget),
				})
			}
		case *ai.AssistantMessage:
			if v != nil {
				text, calls := extractAssistantTraceParts(v, perMsgBudget)
				messages = append(messages, traceMessage{
					Role:      "assistant",
					Content:   text,
					ToolCalls: calls,
				})
			}
		case *ai.ToolResultMessage:
			if v != nil {
				messages = append(messages, traceMessage{
					Role:    "tool",
					Name:    v.ToolName,
					Content: ClipTraceText(extractContentText(v.Content), perMsgBudget),
				})
			}
		}
	}

	var tools []traceToolDef
	if len(aiCtx.System.Tools) > 0 {
		tools = make([]traceToolDef, 0, len(aiCtx.System.Tools))
		for _, t := range aiCtx.System.Tools {
			tools = append(tools, traceToolDef{
				Type: "function",
				Function: traceToolFunction{
					Name:        t.Name,
					Description: ClipTraceText(strings.TrimSpace(t.Description), 160),
				},
			})
		}
	}

	payload := traceModelInput{
		Messages: messages,
		Tools:    tools,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	if len(raw) <= maxBytes {
		return string(raw)
	}
	// If marshaled JSON still exceeds maxBytes (e.g. heavy escaping), drop tool descriptions and tighten message budgets while preserving valid JSON.
	payload.Tools = nil
	tightBudget := max(maxBytes/max(len(payload.Messages)+1, 2), 256)
	for i := range payload.Messages {
		payload.Messages[i].Content = ClipTraceText(payload.Messages[i].Content, tightBudget)
		for j := range payload.Messages[i].ToolCalls {
			payload.Messages[i].ToolCalls[j].Function.Arguments = ClipTraceText(payload.Messages[i].ToolCalls[j].Function.Arguments, 256)
		}
	}
	raw, err = json.Marshal(payload)
	if err != nil {
		return ""
	}
	if len(raw) <= maxBytes {
		return string(raw)
	}
	// 仍超出预算时丢弃 tool_calls，并只保留首条 system 与最后一条对话消息以保证最终 JSON 严格不越界。
	for i := range payload.Messages {
		payload.Messages[i].ToolCalls = nil
	}
	if len(payload.Messages) > 2 {
		kept := make([]traceMessage, 0, 2)
		if payload.Messages[0].Role == "system" {
			kept = append(kept, payload.Messages[0])
		}
		kept = append(kept, payload.Messages[len(payload.Messages)-1])
		payload.Messages = kept
	}
	perMsg := max(maxBytes/max(len(payload.Messages), 1)-64, 64)
	for i := range payload.Messages {
		payload.Messages[i].Content = ClipTraceText(payload.Messages[i].Content, perMsg)
	}
	raw, err = json.Marshal(payload)
	if err != nil {
		return ""
	}
	return string(raw)
}

func extractBlocks(blocks []ai.Content, collectCalls bool, callArgLimit int) ([]string, []traceToolCall) {
	var texts []string
	var calls []traceToolCall
	for _, block := range blocks {
		switch b := block.(type) {
		case ai.TextContent:
			if strings.TrimSpace(b.Text) != "" {
				texts = append(texts, b.Text)
			}
		case *ai.TextContent:
			if b != nil && strings.TrimSpace(b.Text) != "" {
				texts = append(texts, b.Text)
			}
		case ai.ToolCall:
			if collectCalls {
				calls = append(calls, traceToolCall{
					ID:   b.ID,
					Type: "function",
					Function: traceToolCallFunction{
						Name:      b.Name,
						Arguments: ClipTraceText(string(b.Arguments), callArgLimit),
					},
				})
			}
		case *ai.ToolCall:
			if collectCalls && b != nil {
				calls = append(calls, traceToolCall{
					ID:   b.ID,
					Type: "function",
					Function: traceToolCallFunction{
						Name:      b.Name,
						Arguments: ClipTraceText(string(b.Arguments), callArgLimit),
					},
				})
			}
		}
	}
	return texts, calls
}

func extractAssistantTraceParts(msg *ai.AssistantMessage, maxBytes int) (string, []traceToolCall) {
	if msg == nil {
		return "", nil
	}
	texts, calls := extractBlocks(msg.Content, true, max(maxBytes/2, 512))
	return ClipTraceText(strings.Join(texts, "\n"), maxBytes), calls
}

func extractToolNames(tools []ai.Tool) []string {
	if len(tools) == 0 {
		return nil
	}
	names := make([]string, 0, len(tools))
	for _, t := range tools {
		if strings.TrimSpace(t.Name) != "" {
			names = append(names, t.Name)
		}
	}
	return names
}

func summarizeAssistantMessage(msg *ai.AssistantMessage) string {
	if msg == nil {
		return ""
	}
	parts, calls := extractBlocks(msg.Content, true, 0)
	for _, c := range calls {
		parts = append(parts, "[tool_call "+c.Function.Name+"("+c.Function.Arguments+")]")
	}
	return strings.Join(parts, "\n")
}

func extractContentText(blocks []ai.Content) string {
	parts, _ := extractBlocks(blocks, false, 0)
	return strings.Join(parts, "\n")
}

func finishChatSpan(span trace.Span, msg *ai.AssistantMessage, streamErr error, ttftMS int64, hasTTFT bool, capture bool, maxBytes int) {
	if span == nil {
		return
	}
	attrs := make([]attribute.KeyValue, 0, 12)
	if hasTTFT {
		attrs = append(attrs,
			attribute.Int64("latency_first_resp", ttftMS),
			attribute.Int64("magent.llm.ttft_ms", ttftMS),
		)
	}
	if msg != nil {
		if msg.ResponseModel != "" {
			attrs = append(attrs, attribute.String("gen_ai.response.model", string(msg.ResponseModel)))
		}
		total := msg.Usage.Input + msg.Usage.Output
		attrs = append(attrs,
			attribute.Int("gen_ai.usage.input_tokens", msg.Usage.Input),
			attribute.Int("gen_ai.usage.output_tokens", msg.Usage.Output),
			attribute.Int("gen_ai.usage.total_tokens", total),
			attribute.Int("gen_ai.usage.cache_read.input_tokens", msg.Usage.CacheRead),
			attribute.Int("gen_ai.usage.cache_creation.input_tokens", msg.Usage.CacheWrite),
		)
		if msg.StopReason != "" {
			attrs = append(attrs, attribute.StringSlice("gen_ai.response.finish_reasons", []string{string(msg.StopReason)}))
		}
		if capture {
			out := ClipTraceText(summarizeAssistantMessage(msg), maxBytes)
			if out != "" {
				attrs = append(attrs,
					attribute.String("cozeloop.output", out),
					attribute.String("gen_ai.completion", out),
				)
			}
		}
	}
	span.SetAttributes(attrs...)
	if streamErr != nil {
		span.RecordError(streamErr)
		span.SetStatus(codes.Error, streamErr.Error())
	} else if msg != nil && msg.StopReason == ai.StopReasonError {
		errMsg := msg.ErrorMessage
		if errMsg == "" {
			errMsg = string(msg.StopReason)
		}
		span.SetStatus(codes.Error, ClipTraceText(errMsg, 256))
	} else {
		span.SetStatus(codes.Ok, "")
	}
	span.End()
}
