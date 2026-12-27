package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadModelsRejectsInvalidCatalogs(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "empty models list",
			yaml: "models: []\n",
		},
		{
			name: "missing id",
			yaml: "models:\n  - provider: openai\n    api: openai-completions\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "unsupported api",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: unknown-api\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "maxTokens exceeds contextWindow",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: openai-completions\n    contextWindow: 4096\n    maxTokens: 8192\n",
		},
		{
			name: "invalid input modality",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: openai-completions\n    input: [audio]\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "negative cost",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: openai-completions\n    cost:\n      input: -1\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "duplicate provider and id",
			yaml: "models:\n  - id: dup\n    provider: openai\n    api: openai-completions\n    contextWindow: 128000\n    maxTokens: 8192\n  - id: dup\n    provider: openai\n    api: openai-responses\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "invalid thinking level key",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: openai-completions\n    reasoning: true\n    thinkingLevelMap:\n      superhigh: high\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
		{
			name: "invalid thinking level target",
			yaml: "models:\n  - id: test\n    provider: openai\n    api: openai-completions\n    reasoning: true\n    thinkingLevelMap:\n      high: ultra\n    contextWindow: 128000\n    maxTokens: 8192\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "models.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadModels(path); err == nil {
				t.Fatalf("期望非法目录 (%s) 被拒绝", tc.name)
			}
		})
	}
}

func TestLoadModelsDefaultCatalogFile(t *testing.T) {
	catalog, err := LoadModels(filepath.Join("..", "..", "configs", "models.yaml"))
	if err != nil {
		t.Fatalf("LoadModels(configs/models.yaml) 失败: %v", err)
	}
	if len(catalog.Models) == 0 {
		t.Fatal("默认 configs/models.yaml 不应为空")
	}

	found := make(map[string]ModelEntry, len(catalog.Models))
	for _, m := range catalog.Models {
		found[m.Provider+"/"+m.ID] = m
	}
	for _, want := range []string{"openai/deepseek-chat", "openai/gpt-4o-mini", "anthropic/claude-sonnet-4-5", "google/gemini-2.5-flash"} {
		if _, ok := found[want]; !ok {
			t.Fatalf("默认 configs/models.yaml 缺少常见模型 %s", want)
		}
	}
}

func TestLoadModelsTrimsInputModalitiesInPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "models.yaml")
	raw := "models:\n  - id: m1\n    provider: openai\n    api: openai-completions\n    input: [\" text \", \" image \"]\n    contextWindow: 128000\n    maxTokens: 4096\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	catalog, err := LoadModels(path)
	if err != nil {
		t.Fatalf("LoadModels 失败: %v", err)
	}
	if len(catalog.Models[0].Input) != 2 || catalog.Models[0].Input[0] != "text" || catalog.Models[0].Input[1] != "image" {
		t.Fatalf("Input 模态未就地裁剪空白: %#v", catalog.Models[0].Input)
	}
}
