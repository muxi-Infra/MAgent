package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type stubProvider struct {
	id       ai.ProviderID
	models   []*ai.Model
	onStream func(ai.RequestContext)
}

func (p *stubProvider) ID() ai.ProviderID       { return p.id }
func (p *stubProvider) Name() string            { return string(p.id) }
func (p *stubProvider) ChatModels() []*ai.Model { return p.models }
func (p *stubProvider) Stream(_ *ai.Model, req ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	if p.onStream != nil {
		p.onStream(req)
	}
	stream, sink := ai.NewAssistantMessageEventStream()
	sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop})
	return stream
}

func runtimeTestModels() *ai.Models {
	p := &stubProvider{id: "stub", models: []*ai.Model{
		{BaseModel: ai.BaseModel{Provider: "stub", ID: "m1"}, ContextWindow: 1000, MaxTokens: 100},
	}}
	return ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
}

func TestRuntimeProfileValidation(t *testing.T) {
	models := runtimeTestModels()
	if _, err := New(Config{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("缺少 Models 应返回 ErrInvalidConfig: %v", err)
	}
	if _, err := New(Config{Models: models, Profiles: []AgentProfile{
		{Name: "a", Provider: "stub", Model: "missing"},
	}}); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("未知模型应返回 ErrUnknownModel: %v", err)
	}
	if _, err := New(Config{Models: models, Profiles: []AgentProfile{
		{Name: "a", Provider: "stub", Model: "m1"},
		{Name: "a", Provider: "stub", Model: "m1"},
	}}); !errors.Is(err, ErrDuplicateProfile) {
		t.Fatalf("重复 Profile 应返回 ErrDuplicateProfile: %v", err)
	}
	if _, err := New(Config{Models: models, Profiles: []AgentProfile{
		{Name: "a", Provider: "stub", Model: "m1", MaxTurns: -1},
	}}); err == nil {
		t.Fatal("负限额应由解析/校验拒绝")
	}
	if _, err := New(Config{Models: models, Profiles: []AgentProfile{
		{Name: "a", Provider: "stub", Model: "m1", CacheRetention: ai.CacheRetention("forever")},
	}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("非法 CacheRetention 应返回 ErrInvalidConfig: %v", err)
	}
	for _, valid := range []ai.CacheRetention{"", ai.CacheRetentionNone, ai.CacheRetentionShort, ai.CacheRetentionLong} {
		rtValid, err := New(Config{Models: models, Profiles: []AgentProfile{
			{Name: "cache-" + string(valid), Provider: "stub", Model: "m1", CacheRetention: valid},
		}})
		if err != nil {
			t.Fatalf("合法 CacheRetention=%q 不应报错: %v", valid, err)
		}
		gotProf, ok := rtValid.Profile("cache-" + string(valid))
		if !ok || gotProf.CacheRetention != valid {
			t.Fatalf("Profile CacheRetention = %q, want %q", gotProf.CacheRetention, valid)
		}
		_ = rtValid.Close(context.Background())
	}
	// 通过公开 CreateSession + OpenOption 校验审批器装配：nil Approval 不设置 approver，显式 Approval({}) 默认 fail-closed。
	ctx := context.Background()
	rt, err := New(Config{
		Models:       models,
		StoreFactory: jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		Profiles: []AgentProfile{
			{Name: "nil-approval", Provider: "stub", Model: "m1"},
			{Name: "explicit-approval", Provider: "stub", Model: "m1", Approval: &ApprovalPolicy{}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var nilApprover session.Approver
	sNil, err := rt.CreateSession(ctx, "nil-approval", SessionCreateOptions{}, func(o *session.Options) {
		nilApprover = o.Approver
	})
	if err != nil {
		t.Fatalf("CreateSession(nil-approval) failed: %v", err)
	}
	defer func() { _ = sNil.Close(context.Background()) }()
	if nilApprover != nil {
		t.Fatal("nil Approval 应不设置 approver")
	}

	var explicitApprover session.Approver
	sExplicit, err := rt.CreateSession(ctx, "explicit-approval", SessionCreateOptions{}, func(o *session.Options) {
		explicitApprover = o.Approver
	})
	if err != nil {
		t.Fatalf("CreateSession(explicit-approval) failed: %v", err)
	}
	defer func() { _ = sExplicit.Close(context.Background()) }()
	if explicitApprover == nil {
		t.Fatal("显式 Approval 应编译并装配 approver")
	}
	approval, err := explicitApprover.Approve(ctx, session.ApprovalRequest{ToolName: "x"})
	if err != nil || approval.Allow || approval.Reason == "" {
		t.Fatalf("默认 ask 且无 PromptHandler 应 fail-closed: %+v %v", approval, err)
	}

	// 验证 WithPromptHandler 端到端行为：nil Approval 不触发回调，显式 Approval 触发会话级回调。
	var toolTurns int
	callModels := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{&toolCallOnceProvider{turns: &toolTurns}}})
	echoTool := &stubEchoTool{}
	rtCall, err := New(Config{
		Models:       callModels,
		StoreFactory: jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		Tools:        []agent.Tool{echoTool},
		Profiles: []AgentProfile{
			{Name: "nil-approval", Provider: "stub", Model: "m1", Tools: []string{"echo"}},
			{Name: "explicit-approval", Provider: "stub", Model: "m1", Tools: []string{"echo"}, Approval: &ApprovalPolicy{}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	calledNil := false
	toolTurns = 0
	sNilOverride, err := rtCall.CreateSession(ctx, "nil-approval", SessionCreateOptions{},
		WithPromptHandler(func(context.Context, session.ApprovalRequest) (session.Approval, error) {
			calledNil = true
			return session.Approval{Allow: true}, nil
		}),
	)
	if err != nil {
		t.Fatalf("CreateSession(nil-approval + WithPromptHandler) failed: %v", err)
	}
	defer func() { _ = sNilOverride.Close(context.Background()) }()
	if _, err := sNilOverride.Prompt(ctx, session.Input{Text: "hi"}); err != nil {
		t.Fatalf("Prompt(nil-approval) failed: %v", err)
	}
	if err := sNilOverride.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle(nil-approval) failed: %v", err)
	}
	if calledNil {
		t.Fatal("nil Approval 传入 WithPromptHandler 不应触发审批回调")
	}

	calledExplicit := false
	toolTurns = 0
	sOverride, err := rtCall.CreateSession(ctx, "explicit-approval", SessionCreateOptions{},
		WithPromptHandler(func(_ context.Context, req session.ApprovalRequest) (session.Approval, error) {
			calledExplicit = true
			return session.Approval{Allow: req.ToolName == "echo"}, nil
		}),
	)
	if err != nil {
		t.Fatalf("CreateSession(explicit-approval + WithPromptHandler) failed: %v", err)
	}
	defer func() { _ = sOverride.Close(context.Background()) }()
	if _, err := sOverride.Prompt(ctx, session.Input{Text: "hi"}); err != nil {
		t.Fatalf("Prompt(explicit-approval) failed: %v", err)
	}
	if err := sOverride.WaitForIdle(ctx); err != nil {
		t.Fatalf("WaitForIdle(explicit-approval) failed: %v", err)
	}
	if !calledExplicit {
		t.Fatal("explicit Approval 传入 WithPromptHandler 应触发会话级审批回调")
	}
}

type toolCallOnceProvider struct {
	turns *int
}

func (p *toolCallOnceProvider) ID() ai.ProviderID { return "stub" }
func (p *toolCallOnceProvider) Name() string      { return "stub" }
func (p *toolCallOnceProvider) ChatModels() []*ai.Model {
	return []*ai.Model{{BaseModel: ai.BaseModel{Provider: "stub", ID: "m1"}, ContextWindow: 1000, MaxTokens: 100}}
}
func (p *toolCallOnceProvider) Stream(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()
	*p.turns++
	if *p.turns == 1 {
		sink.Done(&ai.AssistantMessage{
			StopReason: ai.StopReasonToolUse,
			Content: []ai.Content{
				ai.ToolCall{ID: "tc-1", Name: "echo", Arguments: []byte("{}")},
			},
		})
	} else {
		sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop})
	}
	return stream
}

type stubEchoTool struct{}

func (t *stubEchoTool) Declaration() ai.Tool {
	return ai.Tool{Name: "echo", Description: "echo", Parameters: []byte(`{"type":"object"}`)}
}
func (t *stubEchoTool) Execute(_ context.Context, _ agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
}

func TestRuntimeCreateOpenSession(t *testing.T) {
	ctx := context.Background()
	models := runtimeTestModels()
	temp := 0.4
	profile := AgentProfile{
		Name:                 "assistant",
		Provider:             "stub",
		Model:                "m1",
		Temperature:          &temp,
		MaxTokens:            50,
		MaxTurns:             4,
		ToolTimeout:          3 * time.Second,
		Approval:             nil,
		SystemPrompt:         "sys",
		MaxRepeatedToolCalls: -1,
	}
	dir := t.TempDir()
	rt, err := New(Config{
		Models:       models,
		Profiles:     []AgentProfile{profile},
		StoreFactory: jsonl.NewFactory(dir, jsonl.Options{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{ID: "sess-1", Cwd: "/tmp"})
	if err != nil {
		t.Fatal(err)
	}
	if s.State().Model == nil || s.State().Model.ID != "m1" {
		t.Fatalf("模型装配异常: %+v", s.State().Model)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.OpenSession(ctx, nil, "assistant"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil store: %v", err)
	}
	// 通过 OpenSessionByID 使用 header 中的 Profile 重新打开
	sByID, err := rt.OpenSessionByID(ctx, "sess-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if sByID.State().Model == nil || sByID.State().Model.ID != "m1" {
		t.Fatalf("OpenSessionByID 恢复模型异常: %+v", sByID.State().Model)
	}
	if err := sByID.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// 直接使用 jsonl.Open 验证底层文件与 Profile 冲突检查
	st, err := jsonl.Open(ctx, filepath.Join(dir, "sess-1.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	s2, err := rt.OpenSession(ctx, st, "")
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	if s2.State().Model == nil || s2.State().Model.ID != "m1" {
		_ = s2.Close(context.Background())
		t.Fatalf("恢复模型异常: %+v", s2.State().Model)
	}
	if s2.State().ThinkingLevel == ai.ThinkingHigh {
		_ = s2.Close(context.Background())
		t.Fatalf("未覆盖时 ThinkingLevel 不应为 high: %q", s2.State().ThinkingLevel)
	}
	if _, err := rt.OpenSession(ctx, st, "other"); !errors.Is(err, ErrProfileMismatch) {
		_ = s2.Close(context.Background())
		t.Fatalf("Profile 不匹配应报错: %v", err)
	}
	if err := s2.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 独立打开新 store 验证 OpenOption 覆盖真正生效到 Session 状态，且不与 s2 共享 store 重复 Close。
	st2, err := jsonl.Open(ctx, filepath.Join(dir, "sess-1.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	s3, err := rt.OpenSession(ctx, st2, "assistant", func(o *session.Options) {
		o.ThinkingLevel = ai.ThinkingHigh
	})
	if err != nil {
		_ = st2.Close()
		t.Fatal(err)
	}
	defer func() { _ = s3.Close(context.Background()) }()
	if s3.State().ThinkingLevel != ai.ThinkingHigh {
		t.Fatalf("OpenOption 覆盖 ThinkingLevel 未生效: got %q, want %q", s3.State().ThinkingLevel, ai.ThinkingHigh)
	}
}

func TestRuntimeRejectsRepeatLimitOneAndClonesProfile(t *testing.T) {
	models := runtimeTestModels()
	if _, err := New(Config{Models: models, Profiles: []AgentProfile{
		{Name: "a", Provider: "stub", Model: "m1", MaxRepeatedToolCalls: 1},
	}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MaxRepeatedToolCalls=1 应返回 ErrInvalidConfig: %v", err)
	}

	temp := 0.5
	rt, err := New(Config{Models: models, Profiles: []AgentProfile{
		{
			Name:        "a",
			Provider:    "stub",
			Model:       "m1",
			Temperature: &temp,
			Approval:    &ApprovalPolicy{Default: ApprovalAllow, Rules: map[string]ApprovalAction{"t": ApprovalDeny}},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := rt.Profile("a")
	if !ok {
		t.Fatal("Profile 未找到")
	}
	*got.Temperature = 0.9
	got.Approval.Rules["t"] = ApprovalAllow

	again, _ := rt.Profile("a")
	if *again.Temperature != 0.5 || again.Approval.Rules["t"] != ApprovalDeny {
		t.Fatalf("修改返回值不应污染 Runtime 内部 Profile: temp=%v rules=%v", *again.Temperature, again.Approval.Rules)
	}
}

func TestRuntimeAutoInjectsReadOffloadTool(t *testing.T) {
	ctx := context.Background()
	models := runtimeTestModels()
	rt, err := New(Config{
		Models:       models,
		Profiles:     []AgentProfile{{Name: "assistant", Provider: "stub", Model: "m1"}},
		StoreFactory: jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
	})
	if err != nil {
		t.Fatal(err)
	}

	offload := session.NewFileOffloadStore(t.TempDir())
	s, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{}, func(o *session.Options) {
		o.Context = &session.ContextPolicy{OffloadStore: offload}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	if !slices.Contains(s.State().Tools, "read_offload") {
		t.Fatalf("配置了 OffloadStore 时应自动注入 read_offload，实际工具: %v", s.State().Tools)
	}

	// 外部通过 OpenOption 或 Config.Tools 传入保留工具名 read_offload / load_skill 应直接拦截报错。
	customTool := tools.NewReadOffloadTool(offload)
	if _, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{}, func(o *session.Options) {
		o.Context = &session.ContextPolicy{OffloadStore: offload}
		o.Tools = append(o.Tools, customTool)
	}); !errors.Is(err, ErrDuplicateTool) {
		t.Fatalf("OpenOption 传入保留名 read_offload 应返回 ErrDuplicateTool，实际: %v", err)
	}
	if _, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{}, func(o *session.Options) {
		o.Tools = append(o.Tools, localEchoTool{name: "load_skill"})
	}); !errors.Is(err, ErrDuplicateTool) {
		t.Fatalf("OpenOption 传入保留名 load_skill 应返回 ErrDuplicateTool，实际: %v", err)
	}
	for _, reserved := range []string{"load_skill", "read_offload"} {
		if _, err := New(Config{
			Models:   models,
			Tools:    []agent.Tool{localEchoTool{name: reserved}},
			Profiles: []AgentProfile{{Name: "assistant", Provider: "stub", Model: "m1"}},
		}); !errors.Is(err, ErrDuplicateTool) {
			t.Fatalf("Config.Tools 传入保留名 %s 应返回 ErrDuplicateTool，实际: %v", reserved, err)
		}
	}
}

func TestRuntimeRequiresStoreFactoryForCreateAndOpenByID(t *testing.T) {
	ctx := context.Background()
	rt, err := New(Config{
		Models:   runtimeTestModels(),
		Profiles: []AgentProfile{{Name: "assistant", Provider: "stub", Model: "m1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{}); !errors.Is(err, ErrStoreFactoryRequired) {
		t.Fatalf("CreateSession without StoreFactory = %v, want ErrStoreFactoryRequired", err)
	}
	if _, err := rt.OpenSessionByID(ctx, "sess-1", "assistant"); !errors.Is(err, ErrStoreFactoryRequired) {
		t.Fatalf("OpenSessionByID without StoreFactory = %v, want ErrStoreFactoryRequired", err)
	}
}

func TestRuntimeDefaultProviderAndModelFallback(t *testing.T) {
	p := &stubProvider{id: "stub", models: []*ai.Model{
		{BaseModel: ai.BaseModel{Provider: "stub", ID: "m1"}, ContextWindow: 1000, MaxTokens: 100},
		{BaseModel: ai.BaseModel{Provider: "stub", ID: "m2"}, ContextWindow: 1000, MaxTokens: 100},
	}}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})

	if _, err := New(Config{
		Models:   models,
		Profiles: []AgentProfile{{Name: "missing-default"}},
	}); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("缺少默认 Provider/Model 应返回 ErrUnknownModel: %v", err)
	}

	rt, err := New(Config{
		Models:          models,
		DefaultProvider: "stub",
		DefaultModel:    "m1",
		Profiles: []AgentProfile{
			{Name: "fallback-both"},
			{Name: "fallback-provider", Model: "m2"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	both, ok := rt.Profile("fallback-both")
	if !ok || both.Provider != "stub" || both.Model != "m1" {
		t.Fatalf("rt.Profile(fallback-both) = %+v, ok=%v, want stub/m1", both, ok)
	}
	provOnly, ok := rt.Profile("fallback-provider")
	if !ok || provOnly.Provider != "stub" || provOnly.Model != "m2" {
		t.Fatalf("rt.Profile(fallback-provider) = %+v, ok=%v, want stub/m2", provOnly, ok)
	}
}

func TestRuntimeProfileSkillsAndTools(t *testing.T) {
	skills := NewMemorySkillRegistry(
		Skill{SkillMeta: SkillMeta{Name: "helper", Description: "协助排查"}, Content: "detail"},
	)
	rt, err := New(Config{
		Models:          runtimeTestModels(),
		DefaultProvider: "stub",
		DefaultModel:    "m1",
		Tools:           []agent.Tool{&stubTool{name: "read"}, &stubTool{name: "write"}},
		Skills:          skills,
		Profiles: []AgentProfile{
			{Name: "assistant", Tools: []string{"*"}, Skills: []string{"helper"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, ok := rt.ProfileSkills("missing"); ok || got != nil {
		t.Fatalf("ProfileSkills(missing) = %+v, %v, want nil, false", got, ok)
	}
	if got, ok := rt.ProfileTools("missing"); ok || got != nil {
		t.Fatalf("ProfileTools(missing) = %+v, %v, want nil, false", got, ok)
	}

	gotSkills, ok := rt.ProfileSkills("assistant")
	if !ok || len(gotSkills) != 1 || gotSkills[0].Name != "helper" {
		t.Fatalf("ProfileSkills(assistant) = %+v, %v", gotSkills, ok)
	}
	gotSkills[0].Name = "mutated"
	againSkills, _ := rt.ProfileSkills("assistant")
	if againSkills[0].Name != "helper" {
		t.Fatalf("修改 ProfileSkills 返回切片不应影响 Runtime 内部状态: %+v", againSkills)
	}

	gotTools, ok := rt.ProfileTools("assistant")
	if !ok {
		t.Fatal("ProfileTools(assistant) should succeed")
	}
	var names []string
	for _, tool := range gotTools {
		names = append(names, tool.Declaration().Name)
	}
	wantNames := []string{"read", "write", "load_skill"}
	if !slices.Equal(names, wantNames) {
		t.Fatalf("ProfileTools(assistant) = %v, want %v", names, wantNames)
	}
	gotTools[0] = nil
	againTools, _ := rt.ProfileTools("assistant")
	if againTools[0] == nil || againTools[0].Declaration().Name != "read" {
		t.Fatalf("修改 ProfileTools 返回切片不应影响 Runtime 内部状态: %+v", againTools)
	}
}

func TestRuntimeSystemPromptOptions(t *testing.T) {
	ctx := context.Background()
	var captured string
	p := &stubProvider{
		id: "stub",
		models: []*ai.Model{
			{BaseModel: ai.BaseModel{Provider: "stub", ID: "m1"}, ContextWindow: 1000, MaxTokens: 100},
		},
		onStream: func(req ai.RequestContext) {
			captured = req.System.Text
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	skills := NewMemorySkillRegistry(
		Skill{SkillMeta: SkillMeta{Name: "helper", Description: "协助排查"}, Content: "detail"},
	)
	rt, err := New(Config{
		Models:          models,
		DefaultProvider: "stub",
		DefaultModel:    "m1",
		Skills:          skills,
		StoreFactory:    jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		Profiles: []AgentProfile{
			{Name: "assistant", SystemPrompt: "base prompt", Skills: []string{"helper"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	runWithOptions := func(t *testing.T, opts ...OpenOption) string {
		t.Helper()
		captured = ""
		s, err := rt.CreateSession(ctx, "assistant", SessionCreateOptions{}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close(context.Background()) }()
		if _, err := s.Prompt(ctx, session.Input{Text: "hi"}); err != nil {
			t.Fatal(err)
		}
		if err := s.WaitForIdle(ctx); err != nil {
			t.Fatal(err)
		}
		return captured
	}

	// 1. WithSystemPrompt 单独使用：替换基础提示词并保留 skillIndex
	got := runWithOptions(t, WithSystemPrompt("override"))
	if strings.Contains(got, "base prompt") || !strings.HasPrefix(got, "override\n\n") || !strings.Contains(got, "helper: 协助排查") {
		t.Fatalf("WithSystemPrompt 未正确保留技能索引: %q", got)
	}

	// 2. WithExtraSystemPrompt 单独使用：追加到 Profile 提示词末尾并保留 skillIndex
	got = runWithOptions(t, WithExtraSystemPrompt("extra"))
	if !strings.HasPrefix(got, "base prompt\n\n") || !strings.Contains(got, "helper: 协助排查") || !strings.HasSuffix(got, "\n\nextra") {
		t.Fatalf("WithExtraSystemPrompt 未正确追加: %q", got)
	}

	// 3. WithSystemPrompt + WithExtraSystemPrompt 组合：保留 skillIndex 且追加 extra
	got = runWithOptions(t, WithSystemPrompt("override"), WithExtraSystemPrompt("extra"))
	if strings.Contains(got, "base prompt") || !strings.HasPrefix(got, "override\n\n") || !strings.Contains(got, "helper: 协助排查") || !strings.HasSuffix(got, "\n\nextra") {
		t.Fatalf("WithSystemPrompt + WithExtraSystemPrompt 组合结果异常: %q", got)
	}

	// 4. WithExtraSystemPrompt 空白字符串不生效
	got = runWithOptions(t, WithExtraSystemPrompt("   "))
	if !strings.HasPrefix(got, "base prompt\n\n") || !strings.Contains(got, "helper: 协助排查") || strings.Contains(got, "   ") {
		t.Fatalf("空白 WithExtraSystemPrompt 不应修改提示词: %q", got)
	}
}

func TestSkillSandboxDirInjectedOnlyForSandboxProfiles(t *testing.T) {
	models := runtimeTestModels()
	skills := NewMemorySkillRegistry(Skill{
		SkillMeta: SkillMeta{Name: "order-report", Description: "生成报表"},
		Content:   "Run scripts/gen.py",
	})
	rt, err := New(Config{
		Models:            models,
		WorkspaceProvider: &noopWorkspaceProvider{},
		SkillSandboxDir:   "/official/",
		Skills:            skills,
		Profiles: []AgentProfile{
			{
				Name:     "sb",
				Provider: "stub",
				Model:    "m1",
				Sandbox:  true,
				Skills:   []string{"order-report"},
			},
			{
				Name:     "plain",
				Provider: "stub",
				Model:    "m1",
				Sandbox:  false,
				Skills:   []string{"order-report"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New runtime failed: %v", err)
	}

	execLoad := func(profileName string) string {
		t.Helper()
		ptools, ok := rt.ProfileTools(profileName)
		if !ok {
			t.Fatalf("missing profile %s", profileName)
		}
		for _, tool := range ptools {
			if tool.Declaration().Name == "load_skill" {
				res, err := tool.Execute(t.Context(), agent.ToolCall{
					ID:        "c1",
					Name:      "load_skill",
					Arguments: json.RawMessage(`{"name":"order-report"}`),
				}, nil)
				if err != nil || res.IsError {
					t.Fatalf("load_skill(%s) failed: res=%+v err=%v", profileName, res, err)
				}
				return res.Content[0].(ai.TextContent).Text
			}
		}
		t.Fatalf("load_skill tool missing on %s", profileName)
		return ""
	}

	gotSB := execLoad("sb")
	if gotSB != "Base directory in sandbox: /official/order-report\n\nRun scripts/gen.py" {
		t.Fatalf("sandbox load_skill = %q", gotSB)
	}
	gotPlain := execLoad("plain")
	if gotPlain != "Run scripts/gen.py" {
		t.Fatalf("non-sandbox load_skill = %q, want raw content", gotPlain)
	}
}

type noopWorkspaceProvider struct{}

func (*noopWorkspaceProvider) Open(context.Context, WorkspaceOpenRequest) (Workspace, error) {
	return nil, errors.New("not used")
}
