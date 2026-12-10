package openai_test

import (
	"encoding/json"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

func TestResolveFillsDefaults(t *testing.T) {
	got := openai.OpenAICompat{}.Resolve()

	if got.MaxTokensField != openai.MaxTokensFieldMaxTokens {
		t.Errorf("MaxTokensField = %q，期望 %q", got.MaxTokensField, openai.MaxTokensFieldMaxTokens)
	}
	if got.ThinkingFormat != openai.ThinkingFormatOpenAI {
		t.Errorf("ThinkingFormat = %q，期望 %q", got.ThinkingFormat, openai.ThinkingFormatOpenAI)
	}
	if got.PromptCacheKeyMode != openai.PromptCacheKeyAuto {
		t.Errorf("PromptCacheKeyMode = %q，期望 %q", got.PromptCacheKeyMode, openai.PromptCacheKeyAuto)
	}

	trueByDefault := map[string]*bool{
		"SupportsUsageInStreaming": got.SupportsUsageInStreaming,
		"SupportsFinishReason":     got.SupportsFinishReason,
	}
	for name, v := range trueByDefault {
		if v == nil || !*v {
			t.Errorf("%s 默认应为 true，实际 %v", name, v)
		}
	}

	falseByDefault := map[string]*bool{
		"SupportsDeveloperRole":               got.SupportsDeveloperRole,
		"SupportsStrictTools":                 got.SupportsStrictTools,
		"RequiresNonNullAssistantContent":     got.RequiresNonNullAssistantContent,
		"RequiresToolResultName":              got.RequiresToolResultName,
		"RequiresAssistantAfterToolResult":    got.RequiresAssistantAfterToolResult,
		"RequiresReasoningContentOnAssistant": got.RequiresReasoningContentOnAssistant,
	}
	for name, v := range falseByDefault {
		if v == nil || *v {
			t.Errorf("%s 默认应为 false，实际 %v", name, v)
		}
	}
}

func TestResolveKeepsExplicitValues(t *testing.T) {
	disabled := false
	got := openai.OpenAICompat{
		MaxTokensField:           openai.MaxTokensFieldMaxCompletionTokens,
		SupportsUsageInStreaming: &disabled,
		ThinkingFormat:           openai.ThinkingFormatDeepSeek,
	}.Resolve()

	if got.MaxTokensField != openai.MaxTokensFieldMaxCompletionTokens {
		t.Errorf("MaxTokensField = %q，期望保留显式值", got.MaxTokensField)
	}
	if *got.SupportsUsageInStreaming {
		t.Error("显式 false 的开关不应被默认值覆盖")
	}
	if got.ThinkingFormat != openai.ThinkingFormatDeepSeek {
		t.Errorf("ThinkingFormat = %q，期望保留显式值", got.ThinkingFormat)
	}
}

func TestPartialConfigKeepsUnsetSwitchesNil(t *testing.T) {
	var c openai.OpenAICompat
	if err := json.Unmarshal([]byte(`{"max_tokens_field":"max_completion_tokens"}`), &c); err != nil {
		t.Fatalf("解码失败: %v", err)
	}
	if c.SupportsUsageInStreaming != nil || c.SupportsFinishReason != nil {
		t.Error("未配置的开关应保持 nil，交由 Resolve 决定默认值")
	}

	resolved := c.Resolve()
	if resolved.MaxTokensField != openai.MaxTokensFieldMaxCompletionTokens {
		t.Errorf("MaxTokensField = %q，期望 %q", resolved.MaxTokensField, openai.MaxTokensFieldMaxCompletionTokens)
	}
	if !*resolved.SupportsUsageInStreaming {
		t.Error("未配置的 SupportsUsageInStreaming 应回落到默认 true")
	}
}
