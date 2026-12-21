package ai_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type memModelsStore struct {
	states map[ai.ProviderID]json.RawMessage
	loads  int
}

func (s *memModelsStore) Load(_ context.Context, provider ai.ProviderID) (json.RawMessage, error) {
	s.loads++
	return s.states[provider], nil
}

func (s *memModelsStore) Save(_ context.Context, provider ai.ProviderID, state json.RawMessage) error {
	if s.states == nil {
		s.states = map[ai.ProviderID]json.RawMessage{}
	}
	s.states[provider] = state
	return nil
}

type refreshProvider struct {
	id        ai.ProviderID
	models    []*ai.Model
	refreshed []*ai.Model
	gotState  json.RawMessage
}

func (p *refreshProvider) ID() ai.ProviderID          { return p.id }
func (p *refreshProvider) Name() string               { return string(p.id) }
func (p *refreshProvider) BaseURL() string            { return "" }
func (p *refreshProvider) Headers() map[string]string { return nil }
func (p *refreshProvider) ChatModels() []*ai.Model    { return p.models }
func (p *refreshProvider) Stream(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Close()
	return s
}

func (p *refreshProvider) StreamSimple(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Close()
	return s
}

func (p *refreshProvider) Refresh(_ context.Context, state json.RawMessage) ([]*ai.Model, json.RawMessage, error) {
	p.gotState = state
	return p.refreshed, json.RawMessage(`{"etag":"v2"}`), nil
}

func TestModelsRefreshUpdatesDynamicModels(t *testing.T) {
	staticOnly := &ai.Model{BaseModel: ai.BaseModel{ID: "static-only", Provider: "fake"}}
	overridden := &ai.Model{BaseModel: ai.BaseModel{ID: "same", Provider: "fake"}}
	refreshedSame := &ai.Model{BaseModel: ai.BaseModel{ID: "same", Provider: "fake", Name: "refreshed"}}
	refreshedNew := &ai.Model{BaseModel: ai.BaseModel{ID: "new", Provider: "fake"}}

	provider := &refreshProvider{
		id:        "fake",
		models:    []*ai.Model{staticOnly, overridden},
		refreshed: []*ai.Model{refreshedSame, refreshedNew},
	}
	store := &memModelsStore{states: map[ai.ProviderID]json.RawMessage{
		"fake": json.RawMessage(`{"etag":"v1"}`),
	}}

	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}, Store: store})
	result, err := models.Refresh(context.Background(), ai.RefreshOptions{})
	if err != nil {
		t.Fatalf("Refresh error: %v", err)
	}
	if result.Models != 2 || len(result.Providers) != 1 {
		t.Fatalf("result = %+v, want 1 provider / 2 models", result)
	}
	if string(provider.gotState) != `{"etag":"v1"}` {
		t.Fatalf("provider state = %s, want previous ETag", provider.gotState)
	}
	if string(store.states["fake"]) != `{"etag":"v2"}` {
		t.Fatalf("stored state = %s, want new ETag", store.states["fake"])
	}

	got := models.ChatModels("fake")
	if len(got) != 3 {
		t.Fatalf("ChatModels len = %d, want 3 (static-only + overridden + new)", len(got))
	}
	byID := map[ai.ModelID]*ai.Model{}
	for _, model := range got {
		byID[model.ID] = model
	}
	if byID["same"].Name != "refreshed" {
		t.Fatalf("same model not overridden, got %+v", byID["same"])
	}
	if _, ok := byID["new"]; !ok {
		t.Fatal("new model missing")
	}
}

func TestModelsRefreshSkipsProvidersWithoutRefresher(t *testing.T) {
	plain := &stubProvider{id: "plain"}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{plain}})
	result, err := models.Refresh(context.Background(), ai.RefreshOptions{})
	if err != nil {
		t.Fatalf("Refresh error: %v", err)
	}
	if len(result.Providers) != 0 || result.Models != 0 {
		t.Fatalf("result = %+v, want empty", result)
	}
}

func TestModelsRefreshForceSkipsStoreState(t *testing.T) {
	provider := &refreshProvider{
		id:        "fake",
		refreshed: []*ai.Model{{BaseModel: ai.BaseModel{ID: "new", Provider: "fake"}}},
	}
	store := &memModelsStore{states: map[ai.ProviderID]json.RawMessage{
		"fake": json.RawMessage(`{"etag":"v1"}`),
	}}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}, Store: store})

	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{Force: true}); err != nil {
		t.Fatalf("Refresh error: %v", err)
	}
	if provider.gotState != nil {
		t.Fatalf("provider state = %s, want nil (Force skips store)", provider.gotState)
	}
	if store.loads != 0 {
		t.Fatalf("store loads = %d, want 0", store.loads)
	}
	if string(store.states["fake"]) != `{"etag":"v2"}` {
		t.Fatalf("stored state = %s, want new ETag", store.states["fake"])
	}
}

func TestModelsRefreshRejectsUnknownProvider(t *testing.T) {
	models := ai.NewModels(ai.ModelsOptions{})
	_, err := models.Refresh(context.Background(), ai.RefreshOptions{
		Providers: []ai.ProviderID{"missing"},
	})

	var modelsErr *ai.ModelsError
	if !errors.As(err, &modelsErr) {
		t.Fatalf("err = %v, want *ai.ModelsError", err)
	}
	if modelsErr.Code != ai.ModelsErrorValidation {
		t.Fatalf("code = %q, want %q", modelsErr.Code, ai.ModelsErrorValidation)
	}
}

func TestModelsRefreshNilModelsPreservesCache(t *testing.T) {
	provider := &refreshProvider{
		id:        "fake",
		refreshed: []*ai.Model{{BaseModel: ai.BaseModel{ID: "cached", Provider: "fake"}}},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})

	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{}); err != nil {
		t.Fatalf("first Refresh error: %v", err)
	}
	// 模拟 ETag 未变更时返回 nil 模型列表
	provider.refreshed = nil
	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{}); err != nil {
		t.Fatalf("second Refresh error: %v", err)
	}

	got := models.ChatModels("fake")
	if len(got) != 1 || got[0].ID != "cached" {
		t.Fatalf("ChatModels = %+v, want cached model preserved", got)
	}
}

func TestModelsRefreshRemovesOfflineModels(t *testing.T) {
	provider := &refreshProvider{
		id: "fake",
		refreshed: []*ai.Model{
			{BaseModel: ai.BaseModel{ID: "a", Provider: "fake"}},
			{BaseModel: ai.BaseModel{ID: "b", Provider: "fake"}},
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{}); err != nil {
		t.Fatalf("first Refresh error: %v", err)
	}
	if len(models.ChatModels("fake")) != 2 {
		t.Fatalf("ChatModels = %+v, want 2", models.ChatModels("fake"))
	}

	provider.refreshed = []*ai.Model{{BaseModel: ai.BaseModel{ID: "b", Provider: "fake"}}}
	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{}); err != nil {
		t.Fatalf("second Refresh error: %v", err)
	}
	got := models.ChatModels("fake")
	if len(got) != 1 || got[0].ID != "b" {
		t.Fatalf("ChatModels = %+v, want only b after remote removal", got)
	}
}

func TestModelsRefreshClonesModels(t *testing.T) {
	refreshed := &ai.Model{
		BaseModel:     ai.BaseModel{ID: "m", Provider: "fake"},
		ContextWindow: 100,
	}
	provider := &refreshProvider{id: "fake", refreshed: []*ai.Model{refreshed}}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
	if _, err := models.Refresh(context.Background(), ai.RefreshOptions{}); err != nil {
		t.Fatalf("Refresh error: %v", err)
	}

	refreshed.ContextWindow = 1
	got := models.ChatModels("fake")
	if len(got) != 1 || got[0].ContextWindow != 100 {
		t.Fatalf("ChatModels = %+v, want cloned model with ContextWindow=100", got)
	}
}
