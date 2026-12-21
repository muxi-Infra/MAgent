package ai

import (
	"errors"
	"sync"
	"testing"
)

type registerProvider struct {
	id     ProviderID
	models []*Model
}

func (p *registerProvider) ID() ProviderID             { return p.id }
func (p *registerProvider) Name() string               { return string(p.id) }
func (p *registerProvider) BaseURL() string            { return "" }
func (p *registerProvider) Headers() map[string]string { return nil }
func (p *registerProvider) ChatModels() []*Model       { return p.models }
func (p *registerProvider) Stream(*Model, RequestContext, StreamOptions) *AssistantMessageEventStream {
	return nil
}
func (p *registerProvider) StreamSimple(*Model, RequestContext, StreamOptions) *AssistantMessageEventStream {
	return nil
}

func TestModelsRegisterOverridesAndValidates(t *testing.T) {
	base := &registerProvider{
		id: "fake",
		models: []*Model{
			{BaseModel: BaseModel{Provider: "fake", ID: "a"}, ContextWindow: 100},
			{BaseModel: BaseModel{Provider: "fake", ID: "b"}, ContextWindow: 200},
		},
	}
	models := NewModels(ModelsOptions{Providers: []Provider{base}})

	extra := &Model{BaseModel: BaseModel{Provider: "fake", ID: "a"}, ContextWindow: 999}
	if err := models.Register(extra); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "fake", ID: "c"}}); err != nil {
		t.Fatalf("Register second failed: %v", err)
	}
	// 注册后修改原对象不应影响已注册数据
	extra.ContextWindow = 1

	got := models.ChatModels("fake")
	if len(got) != 3 || got[0].ID != "a" || got[1].ID != "b" || got[2].ID != "c" {
		t.Fatalf("ChatModels = %+v", got)
	}
	if got[0].ContextWindow != 999 {
		t.Fatalf("同 ID 注册应覆盖 Provider 静态目录: %+v", got[0])
	}
	// 无 Provider 的注册模型也可通过 ChatModels 取得
	orphan := &Model{BaseModel: BaseModel{Provider: "orphan", ID: "x"}}
	if err := models.Register(orphan); err != nil {
		t.Fatal(err)
	}
	if m, ok := models.ChatModel("orphan", "x"); !ok || m == nil || m.ID != "x" {
		t.Fatalf("未注册 Provider 的模型查找失败: %+v %v", m, ok)
	}

	var me *ModelsError
	if err := models.Register(nil); !errors.As(err, &me) || me.Code != ModelsErrorValidation {
		t.Fatalf("nil model 应校验失败: %v", err)
	}
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "fake"}}); !errors.As(err, &me) {
		t.Fatalf("空 ID 应校验失败: %v", err)
	}
	if err := models.Register(&Model{BaseModel: BaseModel{ID: "x"}}); !errors.As(err, &me) {
		t.Fatalf("空 Provider 应校验失败: %v", err)
	}
	if len(models.ChatModels("fake")) != 3 {
		t.Fatal("校验失败不应写入注册表")
	}
}

func TestModelsRegisterConcurrentReadWrite(t *testing.T) {
	models := NewModels(ModelsOptions{})
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "p", ID: "m1"}, ContextWindow: 1}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(v int) {
			defer wg.Done()
			for j := range 50 {
				_ = models.Register(&Model{
					BaseModel:     BaseModel{Provider: "p", ID: "m1"},
					ContextWindow: v*100 + j,
				})
			}
		}(i)
		go func() {
			defer wg.Done()
			for range 50 {
				_ = models.ChatModels("p")
			}
		}()
	}
	wg.Wait()
}

func TestModelsReplaceRegisteredRemovesAbsentModels(t *testing.T) {
	base := &registerProvider{
		id: "fake",
		models: []*Model{
			{BaseModel: BaseModel{Provider: "fake", ID: "static"}},
		},
	}
	models := NewModels(ModelsOptions{Providers: []Provider{base}})
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "fake", ID: "old"}}); err != nil {
		t.Fatal(err)
	}
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "fake", ID: "keep"}}); err != nil {
		t.Fatal(err)
	}

	replacement := []*Model{
		{BaseModel: BaseModel{Provider: "fake", ID: "keep"}, ContextWindow: 500},
		{BaseModel: BaseModel{Provider: "fake", ID: "new"}},
	}
	if err := models.ReplaceRegistered("fake", replacement...); err != nil {
		t.Fatalf("ReplaceRegistered failed: %v", err)
	}
	// 注册后修改原对象不应影响注册表
	replacement[0].ContextWindow = 1

	got := models.ChatModels("fake")
	if len(got) != 3 {
		t.Fatalf("ChatModels = %+v, want static + keep + new", got)
	}
	byID := map[ModelID]*Model{}
	for _, mdl := range got {
		byID[mdl.ID] = mdl
	}
	if _, exists := byID["old"]; exists {
		t.Fatal("old model should be removed by atomic replacement")
	}
	if byID["keep"].ContextWindow != 500 {
		t.Fatalf("keep model not updated or not cloned: %+v", byID["keep"])
	}
	if byID["new"] == nil {
		t.Fatal("new model missing")
	}

	if err := models.ReplaceRegistered("fake"); err != nil {
		t.Fatalf("clear ReplaceRegistered failed: %v", err)
	}
	got = models.ChatModels("fake")
	if len(got) != 1 || got[0].ID != "static" {
		t.Fatalf("ChatModels after clear = %+v, want static only", got)
	}
}

func TestModelsReplaceRegisteredValidatesAtomically(t *testing.T) {
	models := NewModels(ModelsOptions{})
	if err := models.Register(&Model{BaseModel: BaseModel{Provider: "fake", ID: "keep"}}); err != nil {
		t.Fatal(err)
	}

	var me *ModelsError
	if err := models.ReplaceRegistered("fake",
		&Model{BaseModel: BaseModel{Provider: "fake", ID: "new"}},
		&Model{BaseModel: BaseModel{Provider: "other", ID: "x"}},
	); !errors.As(err, &me) || me.Code != ModelsErrorValidation {
		t.Fatalf("provider mismatch should fail validation: %v", err)
	}
	if _, ok := models.ChatModel("fake", "new"); ok {
		t.Fatal("failed ReplaceRegistered must not write partial models")
	}
	if _, ok := models.ChatModel("fake", "keep"); !ok {
		t.Fatal("failed ReplaceRegistered must keep previous registered models")
	}

	if err := models.ReplaceRegistered("", &Model{BaseModel: BaseModel{Provider: "fake", ID: "x"}}); !errors.As(err, &me) {
		t.Fatalf("empty provider should fail validation: %v", err)
	}
	if err := models.ReplaceRegistered("fake", nil); !errors.As(err, &me) {
		t.Fatalf("nil model should fail validation: %v", err)
	}
	if err := models.ReplaceRegistered("fake", &Model{BaseModel: BaseModel{Provider: "fake"}}); !errors.As(err, &me) {
		t.Fatalf("empty model id should fail validation: %v", err)
	}
}

func TestModelsReplaceRegisteredConcurrentReads(t *testing.T) {
	models := NewModels(ModelsOptions{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(v int) {
			defer wg.Done()
			for j := range 50 {
				_ = models.ReplaceRegistered("p", &Model{
					BaseModel:     BaseModel{Provider: "p", ID: "m"},
					ContextWindow: v*100 + j,
				})
			}
		}(i)
		go func() {
			defer wg.Done()
			for range 50 {
				_ = models.ChatModels("p")
			}
		}()
	}
	wg.Wait()
}
