package streamutil

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// ResolvedOptions 是各适配器共用的已解析请求选项，避免在每个 Provider 中重复组装。
type ResolvedOptions struct {
	HTTPClient     *http.Client
	APIKey         string
	BaseURL        string
	Headers        map[string]string
	SamplingParams map[string]any
}

// ResolveCommonOptions 统一解析 HTTP 客户端、凭据、BaseURL、请求头与采样参数。
func ResolveCommonOptions(
	baseClient *http.Client,
	model *ai.Model,
	opts ai.StreamOptions,
	tracker *StatusTracker,
	apiKeyEnv string,
	baseURLEnv string,
) (ResolvedOptions, error) {
	sampling, err := DecodeSamplingParams(model, opts)
	if err != nil {
		return ResolvedOptions{}, err
	}
	return ResolvedOptions{
		HTTPClient:     WrapHTTPClient(baseClient, opts, tracker),
		APIKey:         ResolveAPIKey(opts, apiKeyEnv),
		BaseURL:        ResolveBaseURL(model, opts, baseURLEnv),
		Headers:        MergeHeaders(model, opts),
		SamplingParams: sampling,
	}, nil
}

// DecodeToolSchema 统一解析工具的 JSON Schema，并在非法 JSON 时返回 ModelsErrorValidation。
func DecodeToolSchema(providerName string, tool ai.Tool) (map[string]any, error) {
	if len(tool.Parameters) == 0 {
		return nil, nil
	}
	var schemaMap map[string]any
	if err := json.Unmarshal(tool.Parameters, &schemaMap); err != nil {
		return nil, &ai.ModelsError{
			Code:    ai.ModelsErrorValidation,
			Message: fmt.Sprintf("%s: invalid tool schema for %q: %v", providerName, tool.Name, err),
			Cause:   err,
		}
	}
	if schemaMap == nil {
		return nil, &ai.ModelsError{
			Code:    ai.ModelsErrorValidation,
			Message: fmt.Sprintf("%s: invalid tool schema for %q: parameters must be a JSON object", providerName, tool.Name),
		}
	}
	return schemaMap, nil
}

func firstNonEmptyEnv(env map[string]string, names ...string) string {
	for _, name := range names {
		if v := strings.TrimSpace(env[name]); v != "" {
			return v
		}
	}
	return ""
}

// ResolveAPIKey 优先使用 opts.APIKey，缺失时依次从 opts.Transport.Env 中按环境变量名读取。
func ResolveAPIKey(opts ai.StreamOptions, envNames ...string) string {
	if opts.APIKey != "" {
		return opts.APIKey
	}
	return firstNonEmptyEnv(opts.Transport.Env, envNames...)
}

// ResolveBaseURL 优先使用 model.BaseURL，缺失时依次从 opts.Transport.Env 中按环境变量名读取。
func ResolveBaseURL(model *ai.Model, opts ai.StreamOptions, envNames ...string) string {
	if model != nil && model.BaseURL != "" {
		return model.BaseURL
	}
	return firstNonEmptyEnv(opts.Transport.Env, envNames...)
}

// MergeHeaders 合并模型默认请求头与调用方覆盖请求头，nil 值显式抑制同名默认请求头。
func MergeHeaders(model *ai.Model, opts ai.StreamOptions) map[string]string {
	out := make(map[string]string)
	if model != nil {
		for k, v := range model.Headers {
			out[k] = v
		}
	}
	for k, v := range opts.Transport.Headers {
		if v == nil {
			delete(out, k)
			continue
		}
		out[k] = *v
	}
	return out
}

// DecodeSamplingParams 合并并解码模型级与请求级 SamplingParams，遇到非法 JSON 显式返回校验错误。
func DecodeSamplingParams(model *ai.Model, opts ai.StreamOptions) (map[string]any, error) {
	if (model == nil || len(model.SamplingParams) == 0) && len(opts.Generation.SamplingParams) == 0 {
		return nil, nil
	}
	out := make(map[string]any)
	if model != nil {
		if err := decodeSamplingMap(out, model.SamplingParams, opts.Generation.SamplingParams, "model sampling_param"); err != nil {
			return nil, err
		}
	}
	if err := decodeSamplingMap(out, opts.Generation.SamplingParams, nil, "sampling_param"); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeSamplingMap(dst map[string]any, src, skip map[string]json.RawMessage, label string) error {
	for k, raw := range src {
		if _, overridden := skip[k]; overridden {
			continue
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: fmt.Sprintf("ai: invalid %s %q: %v", label, k, err),
				Cause:   err,
			}
		}
		dst[k] = v
	}
	return nil
}

// ThinkingBudget 将统一的思考档位与可选预算覆盖映射为思考 token 预算。
func ThinkingBudget(level ai.ThinkingLevel, budgets map[ai.ThinkingLevel]int) int64 {
	if level == "" || level == ai.ThinkingOff {
		return 0
	}
	if budgets != nil {
		if b, ok := budgets[level]; ok && b > 0 {
			return int64(b)
		}
	}
	switch level {
	case ai.ThinkingMinimal:
		return 1024
	case ai.ThinkingLow:
		return 4096
	case ai.ThinkingMedium:
		return 10240
	case ai.ThinkingHigh, ai.ThinkingXHigh, ai.ThinkingMax:
		return 20480
	default:
		return 0
	}
}
