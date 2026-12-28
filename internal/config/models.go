package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v4"
)

// ModelCatalog 仅保存平台静态元数据，不读取环境变量或租户凭据。
type ModelCatalog struct {
	Models []ModelDefinition `yaml:"models"`
}

// ModelDefinition 与 SDK 模型共用 YAML 格式，配置层不依赖 SDK。
type ModelDefinition struct {
	ID               string             `yaml:"id"`
	Name             string             `yaml:"name"`
	API              string             `yaml:"api"`
	Provider         string             `yaml:"provider"`
	BaseURL          string             `yaml:"baseUrl"`
	Headers          map[string]string  `yaml:"headers,omitempty"`
	Input            []string           `yaml:"input,omitempty"`
	Cost             ModelCost          `yaml:"cost"`
	ContextWindow    int                `yaml:"contextWindow"`
	MaxTokens        int                `yaml:"maxTokens"`
	Reasoning        bool               `yaml:"reasoning"`
	ThinkingLevelMap map[string]*string `yaml:"thinkingLevelMap,omitempty"`
	PromptCache      ModelPromptCache   `yaml:"promptCache,omitempty"`
	SamplingParams   SamplingParams     `yaml:"samplingParams,omitempty"`
}

type ModelCost struct {
	Input      float64         `yaml:"input"`
	Output     float64         `yaml:"output"`
	CacheRead  float64         `yaml:"cacheRead"`
	CacheWrite float64         `yaml:"cacheWrite"`
	Tiers      []ModelCostTier `yaml:"tiers,omitempty"`
}

type ModelCostTier struct {
	InputTokensAbove int     `yaml:"inputTokensAbove"`
	Input            float64 `yaml:"input"`
	Output           float64 `yaml:"output"`
	CacheRead        float64 `yaml:"cacheRead"`
	CacheWrite       float64 `yaml:"cacheWrite"`
}

type ModelPromptCache struct {
	Short time.Duration `yaml:"short,omitempty"`
	Long  time.Duration `yaml:"long,omitempty"`
}

// SamplingParams 将 YAML 原生标量、数组和对象保存为 SDK 使用的 JSON 值。
type SamplingParams map[string]json.RawMessage

func (p *SamplingParams) UnmarshalYAML(node *yaml.Node) error {
	var raw map[string]any
	if err := node.Decode(&raw); err != nil {
		return err
	}
	params := make(SamplingParams, len(raw))
	for key, value := range raw {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		params[key] = encoded
	}
	*p = params
	return nil
}

func validRates(rates ...float64) bool {
	for _, rate := range rates {
		if rate < 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
			return false
		}
	}
	return true
}

// ValidModelID 校验模型与供应商标识符：非空、无路径分隔符与控制字符且不超过长度上限。
func ValidModelID(value string, limit int) bool {
	if value == "" || value == "." || strings.Contains(value, "..") || strings.ContainsAny(value, "/\\") ||
		!utf8.ValidString(value) || utf8.RuneCountInString(value) > limit {
		return false
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validModelHeaders(headers map[string]string) bool {
	seen := make(map[string]bool, len(headers))
	for key, value := range headers {
		if key == "" || strings.TrimSpace(key) != key || strings.IndexFunc(key, unicode.IsControl) >= 0 ||
			strings.IndexFunc(value, unicode.IsControl) >= 0 {
			return false
		}
		name := strings.ToLower(key)
		if seen[name] {
			return false
		}
		seen[name] = true
		switch name {
		case "authorization", "proxy-authorization", "x-api-key", "api-key", "x-auth-token":
			return false
		}
	}
	return true
}

// LoadModelCatalog 读取全局模型目录，按 (provider, id) 检查唯一性。
func LoadModelCatalog(path string) (*ModelCatalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var catalog ModelCatalog
	if !decodeSingleYAML(data, &catalog) {
		return nil, fmt.Errorf("config: invalid model catalog YAML")
	}
	if len(catalog.Models) == 0 {
		return nil, fmt.Errorf("config: empty model catalog")
	}
	seen := make(map[[2]string]bool)
	for i, model := range catalog.Models {
		if !ValidModelID(model.Provider, 64) || !ValidModelID(model.ID, 128) {
			return nil, fmt.Errorf("config: invalid provider or id at models[%d]", i)
		}
		if !utf8.ValidString(model.Name) || utf8.RuneCountInString(model.Name) > 128 ||
			strings.TrimSpace(model.Name) != model.Name || strings.IndexFunc(model.Name, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("config: invalid models[%d].name", i)
		}
		// 与 SDK 的 API 和 Modality 枚举保持一致，配置层不导入 pkg/ai。
		switch model.API {
		case "openai-completions", "openai-responses", "anthropic-messages", "google-generative-ai":
		default:
			return nil, fmt.Errorf("config: invalid models[%d].api", i)
		}
		modalities := make(map[string]bool)
		for _, input := range model.Input {
			if (input != "text" && input != "image") || modalities[input] {
				return nil, fmt.Errorf("config: invalid or duplicate models[%d].input", i)
			}
			modalities[input] = true
		}
		if model.PromptCache.Short < 0 || model.PromptCache.Long < 0 {
			return nil, fmt.Errorf("config: invalid models[%d].promptCache", i)
		}
		if model.BaseURL != "" && (!validHTTPURL(model.BaseURL) || strings.ContainsAny(model.BaseURL, "?#")) {
			return nil, fmt.Errorf("config: invalid models[%d].baseUrl", i)
		}
		if !validModelHeaders(model.Headers) {
			return nil, fmt.Errorf("config: invalid or sensitive models[%d].headers", i)
		}
		key := [2]string{model.Provider, model.ID}
		if seen[key] {
			return nil, fmt.Errorf("config: duplicate provider and id at models[%d]", i)
		}
		seen[key] = true
		if model.ContextWindow <= 0 || model.MaxTokens <= 0 || model.MaxTokens > model.ContextWindow {
			return nil, fmt.Errorf("config: models[%d] requires positive contextWindow and maxTokens <= contextWindow", i)
		}
		for level, mapped := range model.ThinkingLevelMap {
			switch level {
			case "off", "minimal", "low", "medium", "high", "xhigh", "max":
			default:
				return nil, fmt.Errorf("config: invalid models[%d].thinkingLevelMap key %q", i, level)
			}
			if mapped != nil && (!utf8.ValidString(*mapped) || strings.TrimSpace(*mapped) != *mapped || strings.IndexFunc(*mapped, unicode.IsControl) >= 0) {
				return nil, fmt.Errorf("config: invalid models[%d].thinkingLevelMap value", i)
			}
		}
		cost := model.Cost
		if !validRates(cost.Input, cost.Output, cost.CacheRead, cost.CacheWrite) {
			return nil, fmt.Errorf("config: invalid models[%d].cost", i)
		}
		for j, tier := range cost.Tiers {
			if tier.InputTokensAbove < 0 || !validRates(tier.Input, tier.Output, tier.CacheRead, tier.CacheWrite) {
				return nil, fmt.Errorf("config: invalid models[%d].cost.tiers[%d]", i, j)
			}
		}
	}
	return &catalog, nil
}

// Find 返回可独立覆盖端点和请求参数的模型副本。
func (c *ModelCatalog) Find(provider, modelID string) (ModelDefinition, bool) {
	for _, m := range c.Models {
		if m.Provider != provider || m.ID != modelID {
			continue
		}
		return cloneModelDefinition(m), true
	}
	return ModelDefinition{}, false
}

// FindByID 仅按模型 ID 查找规格字典条目，供网关 /v1/models 同步时跨 provider 补全元数据。
func (c *ModelCatalog) FindByID(modelID string) (ModelDefinition, bool) {
	for _, m := range c.Models {
		if m.ID == modelID {
			return cloneModelDefinition(m), true
		}
	}
	return ModelDefinition{}, false
}

func cloneModelDefinition(m ModelDefinition) ModelDefinition {
	m.Headers = maps.Clone(m.Headers)
	m.Input = slices.Clone(m.Input)
	m.Cost.Tiers = slices.Clone(m.Cost.Tiers)
	m.ThinkingLevelMap = maps.Clone(m.ThinkingLevelMap)
	for level, value := range m.ThinkingLevelMap {
		if value != nil {
			v := *value
			m.ThinkingLevelMap[level] = &v
		}
	}
	m.SamplingParams = maps.Clone(m.SamplingParams)
	for key, value := range m.SamplingParams {
		m.SamplingParams[key] = bytes.Clone(value)
	}
	return m
}
