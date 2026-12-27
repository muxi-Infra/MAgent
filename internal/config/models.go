package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
)

// 本文件定义全局模型目录（configs/models.yaml）的纯配置结构与加载校验。
// 为守住 internal/config 不依赖 pkg/* 的架构红线，字段名称与 yaml tag 严格对齐 pkg/ai.Model，由上层 registry 转换装配。

var validModelAPIs = map[string]struct{}{
	"openai-completions":   {},
	"openai-responses":     {},
	"anthropic-messages":   {},
	"google-generative-ai": {},
}

var validModelModalities = map[string]struct{}{
	"text":  {},
	"image": {},
}

var validThinkingLevels = map[string]struct{}{
	"off":     {},
	"minimal": {},
	"low":     {},
	"medium":  {},
	"high":    {},
	"xhigh":   {},
	"max":     {},
}

// ModelCostTier 描述按输入 Token 阈值分档的阶梯单价（人民币元 / 1M tokens）。
type ModelCostTier struct {
	InputTokensAbove int     `yaml:"inputTokensAbove"`
	Input            float64 `yaml:"input"`
	Output           float64 `yaml:"output"`
	CacheRead        float64 `yaml:"cacheRead"`
	CacheWrite       float64 `yaml:"cacheWrite"`
}

// ModelCost 描述模型基础单价与可选阶梯定价（人民币元 / 1M tokens）。
type ModelCost struct {
	Input      float64         `yaml:"input"`
	Output     float64         `yaml:"output"`
	CacheRead  float64         `yaml:"cacheRead"`
	CacheWrite float64         `yaml:"cacheWrite"`
	Tiers      []ModelCostTier `yaml:"tiers,omitempty"`
}

// ModelPromptCache 描述模型支持的提示缓存保留时长。
type ModelPromptCache struct {
	Short time.Duration `yaml:"short,omitempty"`
	Long  time.Duration `yaml:"long,omitempty"`
}

// ModelEntry 描述全局模型目录中的单个模型元数据（yaml tag 对齐 pkg/ai.Model）。
type ModelEntry struct {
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
	SamplingParams   map[string]any     `yaml:"samplingParams,omitempty"`
}

// ModelCatalog 对应 configs/models.yaml 顶层结构。
type ModelCatalog struct {
	Models []ModelEntry `yaml:"models"`
}

// LoadModels 从 YAML 文件加载并校验平台全局模型目录。
func LoadModels(path string) (ModelCatalog, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ModelCatalog{}, err
	}
	var catalog ModelCatalog
	if err := yaml.Unmarshal(raw, &catalog); err != nil {
		return ModelCatalog{}, err
	}
	if err := catalog.Validate(); err != nil {
		return ModelCatalog{}, err
	}
	return catalog, nil
}

// Validate 校验模型目录的完整性、合法枚举、单价非负与 (provider, id) 唯一性。
func (c *ModelCatalog) Validate() error {
	if c == nil || len(c.Models) == 0 {
		return fmt.Errorf("config: model catalog must contain at least one model")
	}
	seen := make(map[string]struct{}, len(c.Models))
	for i := range c.Models {
		m := &c.Models[i]
		m.ID = strings.TrimSpace(m.ID)
		m.Provider = strings.TrimSpace(m.Provider)
		m.API = strings.TrimSpace(m.API)
		m.BaseURL = strings.TrimSpace(m.BaseURL)
		if m.ID == "" {
			return fmt.Errorf("config: models[%d].id is required", i)
		}
		if m.Provider == "" {
			return fmt.Errorf("config: models[%d].provider is required", i)
		}
		if _, ok := validModelAPIs[m.API]; !ok {
			return fmt.Errorf("config: models[%d] (%s/%s) has unsupported api %q", i, m.Provider, m.ID, m.API)
		}
		if m.BaseURL != "" {
			if err := validateHTTPURL(fmt.Sprintf("models[%d].baseUrl", i), m.BaseURL); err != nil {
				return err
			}
		}
		if m.ContextWindow <= 0 {
			return fmt.Errorf("config: models[%d] (%s/%s) contextWindow must be positive", i, m.Provider, m.ID)
		}
		if m.MaxTokens <= 0 {
			return fmt.Errorf("config: models[%d] (%s/%s) maxTokens must be positive", i, m.Provider, m.ID)
		}
		if m.MaxTokens > m.ContextWindow {
			return fmt.Errorf("config: models[%d] (%s/%s) maxTokens (%d) exceeds contextWindow (%d)", i, m.Provider, m.ID, m.MaxTokens, m.ContextWindow)
		}
		for j, mod := range m.Input {
			trimmed := strings.TrimSpace(mod)
			if _, ok := validModelModalities[trimmed]; !ok {
				return fmt.Errorf("config: models[%d] (%s/%s) has unsupported input modality %q", i, m.Provider, m.ID, mod)
			}
			m.Input[j] = trimmed
		}
		if err := validateModelCost(i, m.Provider, m.ID, m.Cost); err != nil {
			return err
		}
		if m.PromptCache.Short < 0 || m.PromptCache.Long < 0 {
			return fmt.Errorf("config: models[%d] (%s/%s) promptCache durations must be non-negative", i, m.Provider, m.ID)
		}
		for level, mapped := range m.ThinkingLevelMap {
			if _, ok := validThinkingLevels[level]; !ok {
				return fmt.Errorf("config: models[%d] (%s/%s) has unsupported thinkingLevelMap key %q", i, m.Provider, m.ID, level)
			}
			if mapped != nil {
				target := strings.TrimSpace(*mapped)
				if target != "" {
					if _, ok := validThinkingLevels[target]; !ok {
						return fmt.Errorf("config: models[%d] (%s/%s) has unsupported thinkingLevelMap target %q for %q", i, m.Provider, m.ID, *mapped, level)
					}
					*mapped = target
				}
			}
		}
		key := m.Provider + "/" + m.ID
		if _, dup := seen[key]; dup {
			return fmt.Errorf("config: duplicate model %q in catalog", key)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func validateModelCost(idx int, provider, id string, cost ModelCost) error {
	if cost.Input < 0 || cost.Output < 0 || cost.CacheRead < 0 || cost.CacheWrite < 0 {
		return fmt.Errorf("config: models[%d] (%s/%s) cost rates must be non-negative", idx, provider, id)
	}
	for j, tier := range cost.Tiers {
		if tier.InputTokensAbove <= 0 {
			return fmt.Errorf("config: models[%d] (%s/%s) cost.tiers[%d].inputTokensAbove must be positive", idx, provider, id, j)
		}
		if tier.Input < 0 || tier.Output < 0 || tier.CacheRead < 0 || tier.CacheWrite < 0 {
			return fmt.Errorf("config: models[%d] (%s/%s) cost.tiers[%d] rates must be non-negative", idx, provider, id, j)
		}
	}
	return nil
}
