package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// Client 是 OpenAI Chat Completions 适配器。
type Client struct {
	APIKey  string
	BaseURL string
	HTTP    *http.Client
}

// New 创建适配器。
func New(apiKey, baseURL string) *Client {
	if baseURL == "" {
		baseURL = "https://api.openai.com/v1"
	}
	return &Client{
		APIKey:  apiKey,
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{},
	}
}

// Stream 实现 ai.Provider。
func (c *Client) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return func(yield func(ai.StreamEvent, error) bool) {
		started := time.Now()

		if req.APIKey == "" && c.APIKey == "" {
			yield(ai.StreamErrorEvent{}, ai.ErrAuthMissing)
			return
		}
		compat, err := compatOf(req.Model)
		if err != nil {
			yield(ai.StreamErrorEvent{}, err)
			return
		}
		httpReq, err := c.buildRequest(ctx, req, compat)
		if err != nil {
			yield(ai.StreamErrorEvent{}, err)
			return
		}
		resp, err := c.do(httpReq)
		if err != nil {
			yield(ai.StreamErrorEvent{}, err)
			return
		}
		defer func() { _ = resp.Body.Close() }()

		state := newStreamState(req, started)
		if !yield(ai.StreamStartEvent{Partial: state.partial()}, nil) {
			return
		}
		err = readSSE(resp.Body, func(data []byte) error {
			return state.handle(data, yield)
		})
		if errors.Is(err, errStop) {
			return
		}
		if err != nil {
			yield(ai.StreamErrorEvent{Partial: state.partial()}, err)
			return
		}
		state.finish(yield)
	}
}

// buildRequest 把统一请求翻译成 Chat Completions 的 HTTP 请求。
func (c *Client) buildRequest(ctx context.Context, req ai.Request, compat Compat) (*http.Request, error) {
	body := map[string]any{
		"model":    req.Model.ID,
		"messages": wireMessages(req, compat),
		"stream":   true,
	}

	if len(req.Tools) > 0 {
		body["tools"] = wireTools(req.Tools, compat)
	}
	if req.ToolChoice == ai.ToolChoiceAuto || req.ToolChoice == ai.ToolChoiceNone {
		body["tool_choice"] = string(req.ToolChoice)
	}
	if req.Temperature != nil {
		body["temperature"] = *req.Temperature
	}
	if req.MaxTokens != nil && *req.MaxTokens > 0 {
		body[maxTokensField(compat)] = *req.MaxTokens
	}
	if boolValue(compat.SupportsUsageInStreaming, true) {
		body["stream_options"] = map[string]any{"include_usage": true}
	}
	if key := promptCacheKey(req, compat); key != "" {
		body["prompt_cache_key"] = key
	}
	applyThinking(body, req.Thinking, compat)

	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("openai: marshal request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	key := req.APIKey
	if key == "" {
		key = c.APIKey
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+key)
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	return httpReq, nil
}

type wireMessage struct {
	Role       string         `json:"role"`
	Content    any            `json:"content,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []wireToolCall `json:"tool_calls,omitempty"`
}

type wireToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func wireMessages(req ai.Request, compat Compat) []wireMessage {
	out := make([]wireMessage, 0, len(req.Messages)+1)
	role := "system"
	if boolValue(compat.SupportsDeveloperRole, false) {
		role = "developer"
	}
	if req.System != "" {
		out = append(out, wireMessage{Role: role, Content: req.System})
	}
	for _, m := range req.Messages {
		switch v := m.(type) {
		case *ai.UserMessage:
			out = append(out, wireMessage{Role: "user", Content: wireContent(v.Content)})
		case *ai.AssistantMessage:
			out = append(out, wireMessage{
				Role:      "assistant",
				Content:   wireContent(v.Content),
				ToolCalls: wireToolCalls(v.Content),
			})
		case *ai.ToolResultMessage:
			out = append(out, wireMessage{
				Role:       "tool",
				Content:    wireText(v.Content),
				ToolCallID: v.ToolCallID,
			})
		}
	}
	return out
}

func wireContent(blocks []ai.Block) any {
	var text strings.Builder
	parts := make([]map[string]any, 0, len(blocks))
	for _, b := range blocks {
		switch v := b.(type) {
		case ai.TextBlock:
			text.WriteString(v.Text)
		case ai.ImageBlock:
			parts = append(parts, map[string]any{
				"type": "image_url",
				"image_url": map[string]any{
					"url": "data:" + v.MIMEType + ";base64," + v.Data,
				},
			})
		}
	}
	if len(parts) == 0 {
		return text.String()
	}
	if text.Len() > 0 {
		parts = append([]map[string]any{{"type": "text", "text": text.String()}}, parts...)
	}
	return parts
}

func wireText(blocks []ai.Block) string {
	var b strings.Builder
	for _, block := range blocks {
		if t, ok := block.(ai.TextBlock); ok {
			b.WriteString(t.Text)
		}
	}
	return b.String()
}

func wireToolCalls(blocks []ai.Block) []wireToolCall {
	var out []wireToolCall
	for _, block := range blocks {
		tc, ok := block.(ai.ToolCallBlock)
		if !ok {
			continue
		}
		var w wireToolCall
		w.ID = tc.ID
		w.Type = "function"
		w.Function.Name = tc.Name
		w.Function.Arguments = string(tc.Arguments)
		if w.Function.Arguments == "" {
			w.Function.Arguments = "{}"
		}
		out = append(out, w)
	}
	return out
}

type wireTool struct {
	Type     string       `json:"type"`
	Function wireFunction `json:"function"`
}

type wireFunction struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
	Strict      *bool           `json:"strict,omitempty"`
}

func wireTools(tools []ai.ToolDecl, compat Compat) []wireTool {
	out := make([]wireTool, 0, len(tools))
	for _, t := range tools {
		fn := wireFunction{Name: t.Name, Description: t.Description, Parameters: t.Parameters}
		if boolValue(compat.SupportsStrictTools, false) && t.Strict != nil {
			fn.Strict = t.Strict
		}
		out = append(out, wireTool{Type: "function", Function: fn})
	}
	return out
}

func maxTokensField(compat Compat) string {
	if compat.MaxTokensField == MaxTokensFieldMaxCompletionTokens {
		return "max_completion_tokens"
	}
	return "max_tokens"
}

func promptCacheKey(req ai.Request, compat Compat) string {
	if req.SessionID == "" || compat.PromptCacheKeyMode == PromptCacheKeyDisabled {
		return ""
	}
	return req.SessionID
}

func applyThinking(body map[string]any, level ai.ThinkingLevel, compat Compat) {
	if level == "" || level == ai.ThinkingOff {
		return
	}
	switch compat.ThinkingFormat {
	case ThinkingFormatDeepSeek:
		body["thinking"] = map[string]any{"type": "enabled"}
	case ThinkingFormatQwen:
		body["enable_thinking"] = true
	default:
		effort := "medium"
		switch level {
		case ai.ThinkingMinimal:
			effort = "minimal"
		case ai.ThinkingLow:
			effort = "low"
		case ai.ThinkingHigh:
			effort = "high"
		}
		body["reasoning_effort"] = effort
	}
}

// compatOf 把 ModelSpec.ProviderOptions 解码成 Compat 并补默认值。
func compatOf(spec ai.ModelSpec) (Compat, error) {
	var c Compat
	if len(spec.ProviderOptions) > 0 {
		if err := json.Unmarshal(spec.ProviderOptions, &c); err != nil {
			return Compat{}, err
		}
	}
	return c.Resolve(), nil
}
func boolValue(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

// do 发送请求，非 2xx 统一转成 *ai.APIError。
func (c *Client) do(req *http.Request) (*http.Response, error) {
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()
	return nil, apiErrorFrom(resp)
}

func apiErrorFrom(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	var body struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &body)

	message := body.Error.Message
	if message == "" {
		message = strings.TrimSpace(string(data))
	}
	return &ai.APIError{
		StatusCode: resp.StatusCode,
		Code:       body.Error.Code,
		Message:    message,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Retryable:  resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500,
	}
}

func parseRetryAfter(v string) int {
	if v == "" {
		return 0
	}
	if n, err := strconv.Atoi(v); err == nil {
		return n
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return int(d.Seconds())
		}
	}
	return 0
}

// readSSE 逐行读 SSE，把每个 data 交给 handle，[DONE] 结束。
func readSSE(r io.Reader, handle func([]byte) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			return nil
		}
		if err := handle([]byte(data)); err != nil {
			return err
		}
	}
	return scanner.Err()
}

var errStop = errors.New("openai: stream stopped by consumer")

type chunk struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			ToolCalls        []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}
type toolState struct {
	block   int
	id      string
	name    string
	args    strings.Builder
	started bool
}

type streamState struct {
	req       ai.Request
	start     time.Time
	content   []ai.Block
	text      strings.Builder
	thinking  strings.Builder
	textOpen  bool
	thinkOpen bool
	textIdx   int
	thinkIdx  int
	tools     map[int]*toolState
	usage     ai.Usage
	stop      ai.StopReason
	done      bool
}

func newStreamState(req ai.Request, start time.Time) *streamState {
	return &streamState{req: req, start: start, tools: map[int]*toolState{}}
}

func (s *streamState) partial() *ai.AssistantMessage {
	usage := s.usage
	usage.Cost = s.cost()
	return &ai.AssistantMessage{
		Content:       append([]ai.Block(nil), s.content...),
		API:           s.req.Model.API,
		Provider:      s.req.Model.Provider,
		Model:         s.req.Model.ID,
		ThinkingLevel: s.req.Thinking,
		Usage:         usage,
		StopReason:    s.stop,
		Duration:      ai.Millis(time.Since(s.start)),
	}
}

func (s *streamState) handle(data []byte, yield func(ai.StreamEvent, error) bool) error {
	var ch chunk
	if err := json.Unmarshal(data, &ch); err != nil {
		return fmt.Errorf("openai: decode chunk: %w", err)
	}
	if ch.Usage != nil {
		s.usage.Input = ch.Usage.PromptTokens
		s.usage.Output = ch.Usage.CompletionTokens
		s.usage.CacheRead = ch.Usage.PromptTokensDetails.CachedTokens
	}
	for _, choice := range ch.Choices {
		delta := choice.Delta

		if delta.ReasoningContent != "" {
			if !s.thinkOpen {
				s.thinkIdx = len(s.content)
				s.content = append(s.content, ai.ThinkingBlock{})
				s.thinkOpen = true
				if !yield(ai.ThinkingStartEvent{Index: s.thinkIdx}, nil) {
					return errStop
				}
			}
			s.thinking.WriteString(delta.ReasoningContent)
			if !yield(ai.ThinkingDeltaEvent{Index: s.thinkIdx, Delta: delta.ReasoningContent}, nil) {
				return errStop
			}
		}

		if delta.Content != "" {
			if !s.textOpen {
				s.textIdx = len(s.content)
				s.content = append(s.content, ai.TextBlock{})
				s.textOpen = true
				if !yield(ai.TextStartEvent{Index: s.textIdx}, nil) {
					return errStop
				}
			}
			s.text.WriteString(delta.Content)
			if !yield(ai.TextDeltaEvent{Index: s.textIdx, Delta: delta.Content}, nil) {
				return errStop
			}
		}

		for _, tc := range delta.ToolCalls {
			t, ok := s.tools[tc.Index]
			if !ok {
				t = &toolState{block: len(s.content)}
				s.content = append(s.content, ai.ToolCallBlock{})
				s.tools[tc.Index] = t
			}
			if !t.started && tc.ID != "" {
				t.id = tc.ID
				t.name = tc.Function.Name
				t.started = true
				if !yield(ai.ToolCallStartEvent{Index: t.block, ID: t.id, Name: t.name}, nil) {
					return errStop
				}
			}
			if tc.Function.Arguments != "" {
				t.args.WriteString(tc.Function.Arguments)
				if !yield(ai.ToolCallDeltaEvent{Index: t.block, Delta: tc.Function.Arguments}, nil) {
					return errStop
				}
			}
		}

		if choice.FinishReason != "" {
			s.stop = mapStopReason(choice.FinishReason)
		}
	}
	return nil
}

func (s *streamState) finish(yield func(ai.StreamEvent, error) bool) {
	if s.done {
		return
	}
	s.closeText(yield)
	s.closeThinking(yield)
	s.closeTools(yield)
	s.done = true
	yield(ai.StreamDoneEvent{Message: s.partial()}, nil)
}

func (s *streamState) closeText(yield func(ai.StreamEvent, error) bool) {
	if !s.textOpen {
		return
	}
	text := s.text.String()
	s.content[s.textIdx] = ai.TextBlock{Text: text}
	s.textOpen = false
	yield(ai.TextEndEvent{Index: s.textIdx, Content: text}, nil)
}

func (s *streamState) closeThinking(yield func(ai.StreamEvent, error) bool) {
	if !s.thinkOpen {
		return
	}
	thinking := s.thinking.String()
	s.content[s.thinkIdx] = ai.ThinkingBlock{Thinking: thinking}
	s.thinkOpen = false
	yield(ai.ThinkingEndEvent{Index: s.thinkIdx, Content: thinking}, nil)
}

func (s *streamState) closeTools(yield func(ai.StreamEvent, error) bool) {
	indexes := make([]int, 0, len(s.tools))
	for idx := range s.tools {
		indexes = append(indexes, idx)
	}
	sort.Ints(indexes)

	for _, idx := range indexes {
		t := s.tools[idx]
		tc := ai.ToolCallBlock{ID: t.id, Name: t.name}
		raw := t.args.String()
		if raw == "" {
			raw = "{}"
		}
		if json.Valid([]byte(raw)) {
			tc.Arguments = json.RawMessage(raw)
		} else {
			tc.ArgumentsError = raw
		}
		s.content[t.block] = tc
		yield(ai.ToolCallEndEvent{Index: t.block, ToolCall: tc}, nil)
	}
}

func mapStopReason(reason string) ai.StopReason {
	switch reason {
	case "stop":
		return ai.StopNormal
	case "length":
		return ai.StopLength
	case "tool_calls":
		return ai.StopToolUse
	case "content_filter":
		return ai.StopError
	default:
		return ai.StopNormal
	}
}
func (s *streamState) cost() ai.CostBreakdown {
	p := s.req.Model.Pricing
	return ai.CostBreakdown{
		Input:      float64(s.usage.Input) / 1e6 * p.Input,
		Output:     float64(s.usage.Output) / 1e6 * p.Output,
		CacheRead:  float64(s.usage.CacheRead) / 1e6 * p.CacheRead,
		CacheWrite: float64(s.usage.CacheWrite) / 1e6 * p.CacheWrite,
		Total:      float64(s.usage.Input)/1e6*p.Input + float64(s.usage.Output)/1e6*p.Output + float64(s.usage.CacheRead)/1e6*p.CacheRead + float64(s.usage.CacheWrite)/1e6*p.CacheWrite,
	}
}
