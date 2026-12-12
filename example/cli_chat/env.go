package main

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/google"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

// detectProviderFromEnv 加载 .env 并按优先级探测可用的模型 Provider。
func detectProviderFromEnv() (ai.Provider, *ai.Model, error) {
	loadDotEnv()

	if strings.TrimSpace(os.Getenv("OPENAI_API_KEY")) != "" {
		modelID := envOrDefault("OPENAI_TEST_MODEL", "gpt-4o-mini")
		return openai.New(), &ai.Model{
			BaseModel: ai.BaseModel{
				ID:       ai.ModelID(modelID),
				API:      ai.APIOpenAICompletions,
				Provider: "openai",
				BaseURL:  strings.TrimSpace(os.Getenv("OPENAI_BASE_URL")),
			},
			MaxTokens: 2048,
		}, nil
	}

	if strings.TrimSpace(os.Getenv("ANTHROPIC_API_KEY")) != "" {
		modelID := envOrDefault("ANTHROPIC_TEST_MODEL", "claude-3-5-haiku-latest")
		return anthropic.New(), &ai.Model{
			BaseModel: ai.BaseModel{
				ID:       ai.ModelID(modelID),
				API:      ai.APIAnthropicMessages,
				Provider: "anthropic",
			},
			MaxTokens: 2048,
		}, nil
	}

	if strings.TrimSpace(os.Getenv("GEMINI_API_KEY")) != "" || strings.TrimSpace(os.Getenv("GOOGLE_API_KEY")) != "" {
		modelID := envOrDefault("GOOGLE_TEST_MODEL", "gemini-2.5-flash")
		return google.New(), &ai.Model{
			BaseModel: ai.BaseModel{
				ID:       ai.ModelID(modelID),
				API:      ai.APIGoogleGenAI,
				Provider: "google",
			},
			MaxTokens: 2048,
		}, nil
	}

	return nil, nil, errors.New("请至少配置 OPENAI_API_KEY、ANTHROPIC_API_KEY 或 GEMINI_API_KEY 之一（支持通过 .env 文件或环境变量传入）")
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// loadDotEnv 从当前目录向上查找并加载 .env 文件（不覆盖已显式设置的环境变量）。
func loadDotEnv() {
	dir, err := os.Getwd()
	if err != nil {
		return
	}
	var envPath string
	for {
		candidate := filepath.Join(dir, ".env")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			envPath = candidate
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return
		}
		dir = parent
	}

	f, err := os.Open(envPath)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		} else if idx := strings.Index(val, " #"); idx >= 0 {
			val = strings.TrimSpace(val[:idx])
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
}
