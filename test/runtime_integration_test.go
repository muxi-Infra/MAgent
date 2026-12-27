//go:build integration

package arch_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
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

// TestRuntimeIntegration_ProfileSkillsApprovalAndSession 验证从临时目录加载 YAML Profile（含外部
// systemPromptFile、工具白名单、技能与审批规则），经 runtime.New 装配并通过 rt.CreateSession 走完
// 技能加载（load_skill）、审批放行（PromptHandler）、工具执行与会话持久化恢复的完整闭环。
func TestRuntimeIntegration_ProfileSkillsApprovalAndSession(t *testing.T) {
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
			promptText := "需要查询天气时，先调用 load_skill 加载 weather-reporter 技能，再调用 get_weather 工具获取天气，最后用简洁的一句话总结城市天气和温度。\n"
			if err := os.WriteFile(filepath.Join(promptsDir, "weather.md"), []byte(promptText), 0o644); err != nil {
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
    load_skill: allow
systemPromptFile: prompts/weather.md
`
			if err := os.WriteFile(filepath.Join(profileDir, "weather-agent.yaml"), []byte(profileContent), 0o644); err != nil {
				t.Fatalf("写入 Profile 文件失败: %v", err)
			}

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})
			if err := models.Register(tc.model); err != nil {
				t.Fatalf("models.Register 失败: %v", err)
			}

			weatherTool := &integrationWeatherTool{}
			echoTool := &runtimeEchoTool{}
			skillFS := fstest.MapFS{
				"skills/weather-reporter/SKILL.md": {
					Data: []byte("---\nname: weather-reporter\ndescription: 天气播报规范，提供天气总结要点\n---\n查询天气后，用简洁的一句话说明城市名称、天气状况和气温。\n"),
				},
			}
			skillReg := runtime.NewSkillRegistryFromFS(skillFS, "skills")

			var (
				approvalMu    sync.Mutex
				approvedTools []string
			)
			storeDir := t.TempDir()
			rt, err := runtime.New(runtime.Config{
				Models:          models,
				DefaultProvider: tc.model.Provider,
				DefaultModel:    tc.model.ID,
				Tools:           []agent.Tool{weatherTool, echoTool},
				ProfileDirs:     []string{profileDir},
				Skills:          skillReg,
				StoreFactory:    jsonl.NewFactory(storeDir, jsonl.Options{}),
				PromptHandler: func(_ context.Context, req session.ApprovalRequest) (session.Approval, error) {
					approvalMu.Lock()
					approvedTools = append(approvedTools, req.ToolName)
					approvalMu.Unlock()
					t.Logf("[runtime-trace] prompt_handler id=%s tool=%s args=%s -> allow", req.ToolCallID, req.ToolName, req.Arguments)
					return session.Approval{Allow: true}, nil
				},
			})
			if err != nil {
				t.Fatalf("runtime.New 失败: %v", err)
			}
			t.Cleanup(func() { _ = rt.Close(context.Background()) })

			profile, ok := rt.Profile("weather-agent")
			if !ok {
				t.Fatalf("期望 Runtime 加载 weather-agent Profile")
			}
			if !strings.Contains(profile.SystemPrompt, "get_weather") {
				t.Fatalf("期望从 systemPromptFile 加载提示词内容, 实际=%q", profile.SystemPrompt)
			}
			skills, ok := rt.ProfileSkills("weather-agent")
			if !ok || len(skills) != 1 || skills[0].Name != "weather-reporter" {
				t.Fatalf("期望装配技能 weather-reporter, ok=%v skills=%+v", ok, skills)
			}
			compiledTools, ok := rt.ProfileTools("weather-agent")
			if !ok {
				t.Fatalf("期望查询到 weather-agent 工具列表")
			}
			toolNames := make([]string, 0, len(compiledTools))
			for _, tl := range compiledTools {
				toolNames = append(toolNames, tl.Declaration().Name)
			}
			if !slices.Contains(toolNames, "get_weather") || !slices.Contains(toolNames, "load_skill") || slices.Contains(toolNames, "echo_text") {
				t.Fatalf("Profile 工具白名单装配异常: %v", toolNames)
			}

			maxRunRetries := 0
			const sessionID = "sess-runtime-e2e"
			s, err := rt.CreateSession(ctx, "weather-agent", runtime.SessionCreateOptions{
				ID: sessionID,
			}, func(o *session.Options) {
				o.Retry = &session.RetryPolicy{
					MaxTransportRetries: ptrInt(0),
					MaxRunRetries:       &maxRunRetries,
				}
			})
			if err != nil {
				t.Fatalf("rt.CreateSession 失败: %v", err)
			}
			t.Cleanup(func() { _ = s.Close(context.Background()) })

			rec := &sessionRecorder{}
			unsub := rec.subscribe(t, s, nil)
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "请先加载 weather-reporter 技能，再帮我查一下深圳今天的天气。"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			events, finalReply, _, settled, settledErr := rec.snapshot()
			if !settled || settledErr != nil {
				t.Fatalf("结算异常: settled=%v err=%v", settled, settledErr)
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具被调用")
			}
			if echoTool.execCount.Load() != 0 {
				t.Fatalf("未在 Profile 中声明的 echo_text 不应被调用, 实际=%d", echoTool.execCount.Load())
			}

			approvalMu.Lock()
			gotApproved := slices.Clone(approvedTools)
			approvalMu.Unlock()
			if !slices.Contains(gotApproved, "get_weather") {
				t.Fatalf("期望 get_weather 触发 ApprovalPolicy(ask) 并通过 PromptHandler 放行, 实际审批记录=%v", gotApproved)
			}
			if slices.Contains(gotApproved, "load_skill") {
				t.Fatalf("load_skill 已配置 allow 规则，不应进入 PromptHandler: %v", gotApproved)
			}

			var loadedSkill bool
			for _, ev := range events {
				if te, ok := ev.(session.ToolExecutionEnd); ok && te.ToolName == "load_skill" && !te.Result.IsError {
					loadedSkill = true
					break
				}
			}
			if !loadedSkill {
				t.Fatalf("期望通过内置 load_skill 工具成功加载 weather-reporter 技能")
			}

			if strings.TrimSpace(finalReply) == "" {
				t.Fatalf("期望最终回复非空")
			}
			if !strings.Contains(finalReply, "深圳") || (!strings.Contains(finalReply, "22") && !strings.Contains(finalReply, "晴")) {
				t.Fatalf("期望回复包含天气查询关键数据（城市与天气/温度）, 实际回复=%q", finalReply)
			}

			// 验证会话持久化并能通过 Runtime.OpenSessionByID 自动按 Header.Profile 恢复。
			path, err := s.ActivePath(ctx)
			if err != nil {
				t.Fatalf("ActivePath 失败: %v", err)
			}
			if len(path.Items) < 4 {
				t.Fatalf("期望至少持久化 4 条消息条目, 实际=%d", len(path.Items))
			}
			savedLeaf := s.State().LeafID
			if savedLeaf == "" {
				t.Fatalf("期望持久化后 LeafID 非空")
			}
			if err := s.Close(ctx); err != nil {
				t.Fatalf("关闭会话失败: %v", err)
			}

			reopened, err := rt.OpenSessionByID(ctx, sessionID, "")
			if err != nil {
				t.Fatalf("rt.OpenSessionByID 失败: %v", err)
			}
			t.Cleanup(func() { _ = reopened.Close(context.Background()) })
			if reopened.State().LeafID != savedLeaf {
				t.Fatalf("恢复后 LeafID 不一致: got=%s want=%s", reopened.State().LeafID, savedLeaf)
			}

			t.Logf("Runtime 端到端回复=%q, 审批工具=%v, 持久化条目=%d", finalReply, gotApproved, len(path.Items))
		})
	}
}
