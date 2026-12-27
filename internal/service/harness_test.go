package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

// fakePlatformStore 在系统边界模拟 9 张平台表的核心读写语义，供 SessionService 行为测试使用。
type fakePlatformStore struct {
	mu           sync.Mutex
	apps         map[string]storage.App
	sessions     map[string]storage.SessionRecord
	runs         map[string]storage.RunRecord
	dailyUsage   map[string]int64 // key: appID + "|" + statDate
	usageLogs    []storage.UsageLog
	approvalLogs []storage.ApprovalLog
	sessionMem   store.Factory
	pingErr      error

	onCreateRun func(run storage.RunRecord)
	onFinishRun func(runID string, finish storage.RunFinish)
}

func newFakePlatformStore() *fakePlatformStore {
	return &fakePlatformStore{
		apps:       make(map[string]storage.App),
		sessions:   make(map[string]storage.SessionRecord),
		runs:       make(map[string]storage.RunRecord),
		dailyUsage: make(map[string]int64),
		sessionMem: memory.NewFactory(),
	}
}

func (f *fakePlatformStore) putApp(app storage.App) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if app.Status == "" {
		app.Status = storage.AppStatusActive
	}
	f.apps[app.AppID] = app
}

func (f *fakePlatformStore) Ping(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pingErr
}
func (f *fakePlatformStore) Close() error { return nil }

func (f *fakePlatformStore) CreateApp(context.Context, storage.App) (storage.AppView, error) {
	return storage.AppView{}, storage.ErrNotImplemented
}

func (f *fakePlatformStore) GetApp(_ context.Context, appID string) (storage.App, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	app, ok := f.apps[appID]
	if !ok {
		return storage.App{}, storage.ErrNotFound
	}
	return app, nil
}

func (f *fakePlatformStore) GetAppByTokenHash(context.Context, string) (storage.App, error) {
	return storage.App{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) ListActiveApps(context.Context) ([]storage.App, error) {
	return nil, storage.ErrNotImplemented
}
func (f *fakePlatformStore) ListApps(context.Context, storage.AppFilter) ([]storage.AppView, int, error) {
	return nil, 0, storage.ErrNotImplemented
}
func (f *fakePlatformStore) PatchApp(context.Context, string, storage.AppPatch) (storage.AppView, error) {
	return storage.AppView{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) RotateAppToken(context.Context, string, string, time.Time) error {
	return storage.ErrNotImplemented
}
func (f *fakePlatformStore) CreateConfig(context.Context, storage.AppConfig) (storage.AppConfigSummary, error) {
	return storage.AppConfigSummary{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) GetConfig(context.Context, string, int64) (storage.AppConfig, error) {
	return storage.AppConfig{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) ListConfigs(context.Context, string, int, int) ([]storage.AppConfigSummary, int, error) {
	return nil, 0, storage.ErrNotImplemented
}
func (f *fakePlatformStore) SetActiveConfig(context.Context, string, int64) error {
	return storage.ErrNotImplemented
}
func (f *fakePlatformStore) GetSnapshot(context.Context, string) (storage.AppSnapshot, error) {
	return storage.AppSnapshot{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) UpsertSnapshot(context.Context, storage.AppSnapshot) error {
	return storage.ErrNotImplemented
}
func (f *fakePlatformStore) GetOrCreateSandboxAccount(context.Context, string, string, func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return storage.SandboxAccount{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) TouchSandboxAccount(context.Context, string, time.Time) error {
	return storage.ErrNotImplemented
}
func (f *fakePlatformStore) ListStaleSandboxAccounts(context.Context, time.Time) ([]storage.SandboxAccount, error) {
	return nil, storage.ErrNotImplemented
}
func (f *fakePlatformStore) DeleteSandboxAccount(context.Context, string) error {
	return storage.ErrNotImplemented
}

func (f *fakePlatformStore) CreatePersistentSession(ctx context.Context, rec storage.SessionRecord, header store.SessionHeader) (storage.SessionView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.sessions[rec.SessionID]; exists {
		return storage.SessionView{}, storage.ErrAlreadyExists
	}
	st, err := f.sessionMem.Create(ctx, header)
	if err != nil {
		return storage.SessionView{}, err
	}
	_ = st.Close()
	f.sessions[rec.SessionID] = rec
	updated := rec.UpdatedAt
	return storage.SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: &updated,
	}, nil
}

func (f *fakePlatformStore) GetSession(_ context.Context, appID, userID, sessionID string) (storage.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sessions[sessionID]
	if !ok {
		return storage.SessionRecord{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionRecord{}, storage.ErrForbidden
	}
	return rec, nil
}

func (f *fakePlatformStore) ListSessions(_ context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var matched []storage.SessionRecord
	for _, rec := range f.sessions {
		if rec.AppID != appID || rec.UserID != userID {
			continue
		}
		if status != "" && rec.Status != status {
			continue
		}
		matched = append(matched, rec)
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].UpdatedAt.Equal(matched[j].UpdatedAt) {
			return matched[i].SessionID > matched[j].SessionID
		}
		return matched[i].UpdatedAt.After(matched[j].UpdatedAt)
	})
	total := len(matched)
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.SessionView{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.SessionView, 0, end-start)
	for _, rec := range matched[start:end] {
		u := rec.UpdatedAt
		out = append(out, storage.SessionView{
			SessionID: rec.SessionID,
			AgentID:   rec.AgentID,
			Title:     rec.Title,
			Status:    rec.Status,
			CreatedAt: rec.CreatedAt,
			UpdatedAt: &u,
		})
	}
	return out, total, nil
}

func (f *fakePlatformStore) ArchiveSession(_ context.Context, appID, userID, sessionID string, at time.Time) (storage.SessionView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sessions[sessionID]
	if !ok {
		return storage.SessionView{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionView{}, storage.ErrForbidden
	}
	rec.Status = storage.SessionStatusArchived
	rec.UpdatedAt = at
	f.sessions[sessionID] = rec
	u := rec.UpdatedAt
	return storage.SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: &u,
	}, nil
}

func (f *fakePlatformStore) TouchSession(_ context.Context, sessionID string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sessions[sessionID]
	if !ok {
		return storage.ErrNotFound
	}
	rec.UpdatedAt = at
	f.sessions[sessionID] = rec
	return nil
}

func (f *fakePlatformStore) CreateRun(_ context.Context, run storage.RunRecord) error {
	f.mu.Lock()
	cb := f.onCreateRun
	f.runs[run.RunID] = run
	f.mu.Unlock()
	if cb != nil {
		cb(run)
	}
	return nil
}

func (f *fakePlatformStore) FinishRun(_ context.Context, runID string, finish storage.RunFinish) error {
	f.mu.Lock()
	cb := f.onFinishRun
	rec, ok := f.runs[runID]
	if !ok {
		f.mu.Unlock()
		return storage.ErrNotFound
	}
	rec.Status = finish.Status
	rec.StopReason = finish.StopReason
	rec.ErrorMessage = finish.ErrorMessage
	rec.TokenUsage = finish.TokenUsage
	settled := finish.SettledAt
	rec.SettledAt = &settled
	f.runs[runID] = rec
	f.mu.Unlock()
	if cb != nil {
		cb(runID, finish)
	}
	return nil
}

func (f *fakePlatformStore) ConvergeStaleRuns(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}

func (f *fakePlatformStore) GetDailyUsage(_ context.Context, appID, statDate string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dailyUsage[appID+"|"+statDate], nil
}

func (f *fakePlatformStore) AddDailyUsage(_ context.Context, appID, statDate string, deltaTokens int64, _ time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := appID + "|" + statDate
	f.dailyUsage[k] += deltaTokens
	return f.dailyUsage[k], nil
}

func (f *fakePlatformStore) AppendUsageLog(_ context.Context, log storage.UsageLog) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	log.ID = int64(len(f.usageLogs) + 1)
	f.usageLogs = append(f.usageLogs, log)
	return nil
}

func (f *fakePlatformStore) AppendApprovalLog(_ context.Context, log storage.ApprovalLog) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	log.ID = int64(len(f.approvalLogs) + 1)
	f.approvalLogs = append(f.approvalLogs, log)
	return nil
}

func (f *fakePlatformStore) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return memory.NewFactory()
	}
	return f.sessionMem
}

// fakeOffloadService 在边界记录每个会话的卸载读写与归档清理调用。
type fakeOffloadService struct {
	mu           sync.Mutex
	deleteErr    error
	deleted      []string
	createdScope []string
	objects      map[string]string
}

func newFakeOffloadService() *fakeOffloadService {
	return &fakeOffloadService{objects: make(map[string]string)}
}

func (o *fakeOffloadService) ForSession(appID, sessionID string) session.OffloadStore {
	o.mu.Lock()
	o.createdScope = append(o.createdScope, appID+"/"+sessionID)
	o.mu.Unlock()
	return &fakeOffloadStore{svc: o, appID: appID, sessionID: sessionID}
}

func (o *fakeOffloadService) DeleteSession(_ context.Context, appID, sessionID string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.deleteErr != nil {
		return o.deleteErr
	}
	prefix := appID + "/" + sessionID + "/"
	o.deleted = append(o.deleted, appID+"/"+sessionID)
	for k := range o.objects {
		if strings.HasPrefix(k, prefix) {
			delete(o.objects, k)
		}
	}
	return nil
}

type fakeOffloadStore struct {
	svc       *fakeOffloadService
	appID     string
	sessionID string
}

func (s *fakeOffloadStore) Save(_ context.Context, _, toolCallID, content string) (string, error) {
	s.svc.mu.Lock()
	defer s.svc.mu.Unlock()
	ref := fmt.Sprintf("%s/%s/%s", s.appID, s.sessionID, toolCallID)
	s.svc.objects[ref] = content
	return ref, nil
}

func (s *fakeOffloadStore) Read(_ context.Context, ref string, _, _ int) (string, error) {
	s.svc.mu.Lock()
	defer s.svc.mu.Unlock()
	return s.svc.objects[ref], nil
}

// fakeWorkspaceProvider 记录沙箱打开、用户透传与关闭清场事件。
type fakeWorkspaceProvider struct {
	mu      sync.Mutex
	opens   []runtime.WorkspaceOpenRequest
	closes  []string
	onClose func(sessionID string)
}

func (p *fakeWorkspaceProvider) Open(_ context.Context, req runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	p.mu.Lock()
	p.opens = append(p.opens, req)
	p.mu.Unlock()
	return &fakeWorkspace{provider: p, sessionID: req.SessionID}, nil
}

type fakeWorkspace struct {
	provider  *fakeWorkspaceProvider
	sessionID string
}

func (w *fakeWorkspace) Exec(context.Context, runtime.ExecRequest) (runtime.ExecResult, error) {
	return runtime.ExecResult{Stdout: "ok"}, nil
}
func (w *fakeWorkspace) ReadFile(context.Context, string) ([]byte, error) { return nil, nil }
func (w *fakeWorkspace) WriteFile(context.Context, string, []byte) error  { return nil }
func (w *fakeWorkspace) Close() error {
	w.provider.mu.Lock()
	w.provider.closes = append(w.provider.closes, w.sessionID)
	cb := w.provider.onClose
	w.provider.mu.Unlock()
	if cb != nil {
		cb(w.sessionID)
	}
	return nil
}

// scriptedProvider 是可控流式大模型边界 fake，允许按顺序脚本化流式事件与工具调用。
type scriptedProvider struct {
	id       ai.ProviderID
	models   []*ai.Model
	mu       sync.Mutex
	calls    int
	handlers []func(ctx context.Context, call int, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink)
	fallback func(ctx context.Context, call int, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink)
}

func (p *scriptedProvider) ID() ai.ProviderID          { return p.id }
func (p *scriptedProvider) Name() string               { return string(p.id) }
func (p *scriptedProvider) BaseURL() string            { return "" }
func (p *scriptedProvider) Headers() map[string]string { return nil }
func (p *scriptedProvider) ChatModels() []*ai.Model    { return p.models }

func (p *scriptedProvider) Stream(model *ai.Model, req ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	p.mu.Lock()
	call := p.calls
	p.calls++
	var fn func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink)
	if call < len(p.handlers) {
		fn = p.handlers[call]
	} else {
		fn = p.fallback
	}
	p.mu.Unlock()

	stream, sink := ai.NewAssistantMessageEventStream()
	streamCtx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-stream.Closed():
			cancel()
		case <-streamCtx.Done():
		}
	}()
	go func() {
		defer cancel()
		defer sink.Close()
		if fn != nil {
			fn(streamCtx, call, model, req, sink)
			return
		}
		sink.Done(&ai.AssistantMessage{
			Provider:   model.Provider,
			Model:      model.ID,
			Content:    []ai.Content{ai.TextContent{Text: "ok"}},
			StopReason: ai.StopReasonStop,
			Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
		})
	}()
	return stream
}

func (p *scriptedProvider) StreamSimple(model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.Stream(model, req, opts)
}

// testEnv 组装完整 SessionService 与真实 pkg/runtime，方便按切片构造最小场景。
type testEnv struct {
	t         *testing.T
	store     *fakePlatformStore
	offload   *fakeOffloadService
	workspace *fakeWorkspaceProvider
	provider  *scriptedProvider
	runtimes  map[string]*runtime.Runtime
	readyErr  map[string]error
	svc       *SessionService
	cfg       config.Config
	mu        sync.Mutex
}

func newTestEnv(t *testing.T, opts ...func(*testEnv)) *testEnv {
	t.Helper()
	cfg := config.Default()
	st := newFakePlatformStore()
	off := newFakeOffloadService()
	ws := &fakeWorkspaceProvider{}
	prov := &scriptedProvider{
		id: "openai",
		models: []*ai.Model{
			{BaseModel: ai.BaseModel{Provider: "openai", ID: "m1"}, ContextWindow: 4096, MaxTokens: 512},
			{BaseModel: ai.BaseModel{Provider: "openai", ID: "m2"}, ContextWindow: 4096, MaxTokens: 512},
		},
	}

	env := &testEnv{
		t:         t,
		store:     st,
		offload:   off,
		workspace: ws,
		provider:  prov,
		runtimes:  make(map[string]*runtime.Runtime),
		readyErr:  make(map[string]error),
		cfg:       cfg,
	}
	st.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			AllowedModels:         []string{"openai/m1", "openai/m2"},
			MaxQPS:                100,
			MaxConcurrentRuns:     10,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       100000,
		},
	})
	for _, opt := range opts {
		opt(env)
	}

	env.svc = NewSessionService(ServiceDependencies{
		RootCtx:      context.Background(),
		Config:       env.cfg,
		Store:        env.store,
		SessionStore: env.store,
		Offload:      env.offload,
		GetRuntime: func(appID string) (*runtime.Runtime, error) {
			env.mu.Lock()
			rt, ok := env.runtimes[appID]
			env.mu.Unlock()
			if !ok {
				return nil, ErrNotFound
			}
			return rt, nil
		},
		CheckAgentReady: func(_ context.Context, appID, agentID string) error {
			env.mu.Lock()
			err := env.readyErr[appID+"/"+agentID]
			rt := env.runtimes[appID]
			env.mu.Unlock()
			if err != nil {
				return err
			}
			if rt == nil {
				return ErrNotFound
			}
			if _, ok := rt.Profile(agentID); !ok {
				return ErrProfileUnavailable
			}
			return nil
		},
	})
	return env
}

func (e *testEnv) mountRuntime(appID string, profiles []runtime.AgentProfile, extraTools ...agent.Tool) *runtime.Runtime {
	e.t.Helper()
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{e.provider}})
	rt, err := runtime.New(runtime.Config{
		Models:            models,
		AppID:             appID,
		Profiles:          profiles,
		Tools:             extraTools,
		OffloadStore:      e.offload.ForSession(appID, ""),
		WorkspaceProvider: e.workspace,
		LazyWorkspace:     true,
		PromptHandler:     e.svc.PromptHandler(),
	})
	if err != nil {
		e.t.Fatalf("runtime.New failed: %v", err)
	}
	e.mu.Lock()
	e.runtimes[appID] = rt
	e.mu.Unlock()
	e.t.Cleanup(func() { _ = rt.Close(context.Background()) })
	return rt
}

func collectStream(t *testing.T, stream *RunStream, timeout time.Duration) []StreamFrame {
	t.Helper()
	defer stream.Close()
	var frames []StreamFrame
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case f, ok := <-stream.Events:
			if !ok {
				return frames
			}
			frames = append(frames, f)
		case <-timer.C:
			t.Fatalf("collectStream timed out after %s, got %d frames", timeout, len(frames))
		}
	}
}

func decodeSettled(t *testing.T, frames []StreamFrame) RunSettledEvent {
	t.Helper()
	if len(frames) == 0 {
		t.Fatal("expected non-empty stream frames")
	}
	last := frames[len(frames)-1]
	if last.Event != "run_settled" {
		t.Fatalf("last frame event = %q, want run_settled", last.Event)
	}
	var ev RunSettledEvent
	if err := json.Unmarshal(last.Data, &ev); err != nil {
		t.Fatalf("unmarshal run_settled failed: %v", err)
	}
	return ev
}

var errSimulatedOSS = errors.New("oss temporary failure")
