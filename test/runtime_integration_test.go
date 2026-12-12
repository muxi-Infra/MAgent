//go:build integration

package arch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type runtimeEchoTool struct {
	execCount atomic.Int32
}

func (t *runtimeEchoTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "echo_text",
		Description: "原样回显输入文本",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
	}
}

func (t *runtimeEchoTool) Execute(_ context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	t.execCount.Add(1)
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: string(call.Arguments)}},
	}, nil
}

// TestRuntimeIntegration_ToolAndSkillRegistriesWithSession 验证 runtime 层的 ToolRegistry 白名单筛选、
// SkillRegistry 按需加载与真实 Session + 模型调用的端到端联动。
func TestRuntimeIntegration_ToolAndSkillRegistriesWithSession(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			weatherTool := &integrationWeatherTool{}
			echoTool := &runtimeEchoTool{}
			toolReg, err := runtime.NewToolRegistry(weatherTool, echoTool)
			if err != nil {
				t.Fatalf("NewToolRegistry 失败: %v", err)
			}

			selectedTools, err := toolReg.Select([]string{"get_weather"})
			if err != nil {
				t.Fatalf("ToolRegistry.Select 失败: %v", err)
			}

			skillFS := fstest.MapFS{
				"skills/weather-reporter/SKILL.md": {
					Data: []byte("---\nname: weather-reporter\ndescription: 天气播报格式规范\n---\n查询天气后，用一句话总结天气并在回复末尾严格附加标记：[WEATHER-SKILL]\n"),
				},
			}
			skillReg := runtime.NewSkillRegistryFromFS(skillFS, "skills")
			metas, err := skillReg.List(ctx)
			if err != nil {
				t.Fatalf("SkillRegistry.List 失败: %v", err)
			}
			if len(metas) != 1 || metas[0].Name != "weather-reporter" {
				t.Fatalf("期望发现 1 个技能 weather-reporter, 实际=%+v", metas)
			}

			skill, err := skillReg.Get(ctx, "weather-reporter")
			if err != nil {
				t.Fatalf("SkillRegistry.Get 失败: %v", err)
			}

			policy := runtime.ApprovalPolicy{
				Default: runtime.ApprovalAsk,
				Rules: map[string]runtime.ApprovalAction{
					"get_weather": runtime.ApprovalAllow,
				},
			}
			if err := policy.Validate(); err != nil {
				t.Fatalf("ApprovalPolicy.Validate 失败: %v", err)
			}

			storePath := filepath.Join(t.TempDir(), "runtime-session.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-runtime-integration",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			systemPrompt := fmt.Sprintf("需要查询天气时必须调用 get_weather 工具。\n遵循以下技能指令：\n%s", skill.Content)
			s := openIntegrationSession(t, ctx, tc, st, systemPrompt, func(o *session.Options) {
				o.Tools = selectedTools
			})

			rec := &sessionRecorder{}
			unsub := rec.subscribe(t, s, nil)
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下深圳今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			_, finalReply, _, settled, settledErr := rec.snapshot()
			if !settled || settledErr != nil {
				t.Fatalf("结算异常: settled=%v err=%v", settled, settledErr)
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具被调用")
			}
			if echoTool.execCount.Load() != 0 {
				t.Fatalf("未选中的 echo_text 不应被调用, 实际=%d", echoTool.execCount.Load())
			}
			if !strings.Contains(finalReply, "[WEATHER-SKILL]") {
				t.Fatalf("期望回复遵循技能规范包含 [WEATHER-SKILL], 实际回复=%q", finalReply)
			}
			t.Logf("runtime 联动回复=%q", finalReply)
		})
	}
}

// TestRuntimeIntegration_ProfileLoaderWithSession 验证从本地目录加载 *.yaml AgentProfile（含外部 systemPromptFile），
// 按 Profile 声明筛选工具、加载技能并驱动真实 Session 完成端到端调用。
func TestRuntimeIntegration_ProfileLoaderWithSession(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			profileDir := t.TempDir()
			promptsDir := filepath.Join(profileDir, "prompts")
			if err := os.MkdirAll(promptsDir, 0o755); err != nil {
				t.Fatalf("创建 prompts 目录失败: %v", err)
			}
			if err := os.WriteFile(filepath.Join(promptsDir, "weather.md"), []byte("需要查询天气时必须调用 get_weather 工具。\n"), 0o644); err != nil {
				t.Fatalf("写入外部提示词文件失败: %v", err)
			}
			profileContent := `description: 天气查询专员
tools:
  - get_weather
skills:
  - weather-reporter
approval:
  default: ask
  rules:
    get_weather: allow
systemPromptFile: prompts/weather.md
`
			if err := os.WriteFile(filepath.Join(profileDir, "weather-agent.yaml"), []byte(profileContent), 0o644); err != nil {
				t.Fatalf("写入 Profile 文件失败: %v", err)
			}

			profiles, err := runtime.LoadProfilesFromDir(profileDir)
			if err != nil {
				t.Fatalf("LoadProfilesFromDir 失败: %v", err)
			}
			if len(profiles) != 1 {
				t.Fatalf("期望加载 1 个 Profile, 实际=%d", len(profiles))
			}
			profile := profiles[0]
			if profile.Name != "weather-agent" {
				t.Fatalf("期望 Profile 名称为 weather-agent, 实际=%q", profile.Name)
			}

			weatherTool := &integrationWeatherTool{}
			echoTool := &runtimeEchoTool{}
			toolReg, err := runtime.NewToolRegistry(weatherTool, echoTool)
			if err != nil {
				t.Fatalf("NewToolRegistry 失败: %v", err)
			}
			selectedTools, err := toolReg.Select(profile.Tools)
			if err != nil {
				t.Fatalf("ToolRegistry.Select 失败: %v", err)
			}

			skillFS := fstest.MapFS{
				"skills/weather-reporter/SKILL.md": {
					Data: []byte("---\nname: weather-reporter\ndescription: 天气播报格式规范\n---\n查询天气后，用一句话总结天气并在回复末尾严格附加标记：[WEATHER-SKILL]\n"),
				},
			}
			skillReg := runtime.NewSkillRegistryFromFS(skillFS, "skills")

			var promptParts []string
			promptParts = append(promptParts, profile.SystemPrompt)
			for _, skillName := range profile.Skills {
				sk, err := skillReg.Get(ctx, skillName)
				if err != nil {
					t.Fatalf("SkillRegistry.Get(%q) 失败: %v", skillName, err)
				}
				promptParts = append(promptParts, sk.Content)
			}

			storePath := filepath.Join(t.TempDir(), "runtime-profile-session.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-runtime-profile-integration",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			s := openIntegrationSession(t, ctx, tc, st, strings.Join(promptParts, "\n"), func(o *session.Options) {
				o.Tools = selectedTools
			})

			rec := &sessionRecorder{}
			unsub := rec.subscribe(t, s, nil)
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下广州今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			_, finalReply, _, settled, settledErr := rec.snapshot()
			if !settled || settledErr != nil {
				t.Fatalf("结算异常: settled=%v err=%v", settled, settledErr)
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具被调用")
			}
			if echoTool.execCount.Load() != 0 {
				t.Fatalf("未在 Profile 中声明的 echo_text 不应被调用, 实际=%d", echoTool.execCount.Load())
			}
			if !strings.Contains(finalReply, "[WEATHER-SKILL]") {
				t.Fatalf("期望回复遵循技能规范包含 [WEATHER-SKILL], 实际回复=%q", finalReply)
			}
			t.Logf("Profile 驱动回复=%q", finalReply)
		})
	}
}
