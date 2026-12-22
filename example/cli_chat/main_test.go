package main

import (
	"context"
	"os"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type cliStubProvider struct {
	id     ai.ProviderID
	models []*ai.Model
}

func (p *cliStubProvider) ID() ai.ProviderID          { return p.id }
func (p *cliStubProvider) Name() string               { return string(p.id) }
func (p *cliStubProvider) BaseURL() string            { return "" }
func (p *cliStubProvider) Headers() map[string]string { return nil }
func (p *cliStubProvider) ChatModels() []*ai.Model    { return p.models }
func (p *cliStubProvider) Stream(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, _ := ai.NewAssistantMessageEventStream()
	return stream
}
func (p *cliStubProvider) StreamSimple(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, _ := ai.NewAssistantMessageEventStream()
	return stream
}

// TestCLIConfigSmoke 验证示例自带的 profiles 与 skills 目录能通过 Runtime 完整校验与会话装配。
func TestCLIConfigSmoke(t *testing.T) {
	ctx := context.Background()
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{
			&cliStubProvider{
				id: "stub",
				models: []*ai.Model{
					{BaseModel: ai.BaseModel{Provider: "stub", ID: "m1"}, ContextWindow: 4096, MaxTokens: 512},
				},
			},
		},
	})

	rt, err := runtime.New(runtime.Config{
		Models:          models,
		DefaultProvider: "stub",
		DefaultModel:    "m1",
		Tools:           newWorkspaceTools(t.TempDir()),
		ProfileDirs:     []string{"profiles"},
		Skills:          runtime.NewSkillRegistryFromFS(os.DirFS("skills"), "."),
		Host:            &cliHost{},
		StoreFactory:    jsonl.NewFactory(t.TempDir(), jsonl.Options{RecoverTruncatedTail: true}),
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}

	profile, ok := rt.Profile("assistant")
	if !ok {
		t.Fatal("未加载到 assistant profile")
	}
	if profile.Provider != "stub" || profile.Model != "m1" {
		t.Fatalf("默认模型兜底异常: provider=%q model=%q", profile.Provider, profile.Model)
	}
	if skills, ok := rt.ProfileSkills("assistant"); !ok || len(skills) == 0 {
		t.Fatalf("未加载到 assistant skills: ok=%v len=%d", ok, len(skills))
	}
	if tools, ok := rt.ProfileTools("assistant"); !ok || len(tools) == 0 {
		t.Fatalf("未加载到 assistant tools: ok=%v len=%d", ok, len(tools))
	}

	sess, err := rt.CreateSession(ctx, "assistant", runtime.SessionCreateOptions{ID: "smoke-1", Cwd: t.TempDir()}, runtime.WithSystemPrompt("override"))
	if err != nil {
		t.Fatalf("CreateSession 失败: %v", err)
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Close 失败: %v", err)
	}
}
