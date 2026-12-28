package arch_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

// e2ePlatformStore 在内存中完整模拟平台治理表与 SDK 会话存储，支撑 HTTP/SSE 全链路集成测试。
type e2ePlatformStore struct {
	mu           sync.Mutex
	apps         map[string]storage.App
	configs      map[string]map[int64]storage.AppConfig
	snapshots    map[string]storage.AppSnapshot
	sessions     map[string]storage.SessionRecord
	runs         map[string]storage.RunRecord
	dailyUsage   map[string]int64
	usageLogs    []storage.UsageLog
	approvalLogs []storage.ApprovalLog
	nextConfigID int64
	sessionMem   store.Factory
}

func newE2EPlatformStore() *e2ePlatformStore {
	return &e2ePlatformStore{
		apps:       make(map[string]storage.App),
		configs:    make(map[string]map[int64]storage.AppConfig),
		snapshots:  make(map[string]storage.AppSnapshot),
		sessions:   make(map[string]storage.SessionRecord),
		runs:       make(map[string]storage.RunRecord),
		dailyUsage: make(map[string]int64),
		sessionMem: memory.NewFactory(),
	}
}

func (s *e2ePlatformStore) hasApprovalDecision(toolCallID string, decision storage.ApprovalDecision) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range s.approvalLogs {
		if entry.ToolCallID == toolCallID && entry.Decision == decision {
			return true
		}
	}
	return false
}

func (s *e2ePlatformStore) Ping(context.Context) error { return nil }
func (s *e2ePlatformStore) Close() error               { return nil }
func (s *e2ePlatformStore) CreateApp(_ context.Context, app storage.App) (storage.AppView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.apps[app.AppID]; exists {
		return storage.AppView{}, storage.ErrAlreadyExists
	}
	s.apps[app.AppID] = app
	return storage.BuildAppView(app), nil
}
func (s *e2ePlatformStore) GetApp(_ context.Context, appID string) (storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.App{}, storage.ErrNotFound
	}
	return app, nil
}
func (s *e2ePlatformStore) GetAppByTokenHash(_ context.Context, tokenHash string) (storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, app := range s.apps {
		if app.TokenHash == tokenHash {
			return app, nil
		}
	}
	return storage.App{}, storage.ErrNotFound
}
func (s *e2ePlatformStore) ListActiveApps(context.Context) ([]storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []storage.App
	for _, app := range s.apps {
		if app.Status == storage.AppStatusActive {
			out = append(out, app)
		}
	}
	return out, nil
}
func (s *e2ePlatformStore) ListApps(_ context.Context, filter storage.AppFilter) ([]storage.AppView, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []storage.App
	for _, app := range s.apps {
		if filter.Status != nil && app.Status != *filter.Status {
			continue
		}
		matched = append(matched, app)
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].AppID < matched[j].AppID })
	total := len(matched)
	page, pageSize := filter.Page, filter.PageSize
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.AppView{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.AppView, 0, end-start)
	for _, app := range matched[start:end] {
		out = append(out, storage.BuildAppView(app))
	}
	return out, total, nil
}
func (s *e2ePlatformStore) PatchApp(_ context.Context, appID string, patch storage.AppPatch) (storage.AppView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.AppView{}, storage.ErrNotFound
	}
	if patch.Status != nil {
		app.Status = *patch.Status
	}
	app.UpdatedAt = patch.UpdatedAt
	s.apps[appID] = app
	return storage.BuildAppView(app), nil
}
func (s *e2ePlatformStore) RotateAppToken(_ context.Context, appID, newHash string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.ErrNotFound
	}
	app.TokenHash = newHash
	app.UpdatedAt = at
	s.apps[appID] = app
	return nil
}
func (s *e2ePlatformStore) CreateConfig(_ context.Context, cfg storage.AppConfig) (storage.AppConfigSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextConfigID++
	cfg.ID = s.nextConfigID
	if s.configs[cfg.AppID] == nil {
		s.configs[cfg.AppID] = make(map[int64]storage.AppConfig)
	}
	s.configs[cfg.AppID][cfg.ID] = cfg
	return storage.AppConfigSummary{
		ID:             cfg.ID,
		Name:           cfg.Name,
		ConfigMode:     cfg.ConfigMode,
		NacosNamespace: cfg.NacosNamespace,
		NacosGroup:     cfg.NacosGroup,
		NacosDataID:    cfg.NacosDataID,
		CreatedAt:      cfg.CreatedAt,
	}, nil
}
func (s *e2ePlatformStore) GetConfig(_ context.Context, appID string, id int64) (storage.AppConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg, ok := s.configs[appID][id]
	if !ok {
		return storage.AppConfig{}, storage.ErrNotFound
	}
	return cfg, nil
}
func (s *e2ePlatformStore) ListConfigs(_ context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []storage.AppConfig
	for _, cfg := range s.configs[appID] {
		list = append(list, cfg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID > list[j].ID })
	total := len(list)
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.AppConfigSummary{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.AppConfigSummary, 0, end-start)
	for _, cfg := range list[start:end] {
		out = append(out, storage.AppConfigSummary{
			ID:             cfg.ID,
			Name:           cfg.Name,
			ConfigMode:     cfg.ConfigMode,
			NacosNamespace: cfg.NacosNamespace,
			NacosGroup:     cfg.NacosGroup,
			NacosDataID:    cfg.NacosDataID,
			CreatedAt:      cfg.CreatedAt,
		})
	}
	return out, total, nil
}
func (s *e2ePlatformStore) SetActiveConfig(_ context.Context, appID string, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.ErrNotFound
	}
	v := id
	app.ActiveConfigID = &v
	s.apps[appID] = app
	return nil
}
func (s *e2ePlatformStore) GetSnapshot(_ context.Context, appID string) (storage.AppSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, ok := s.snapshots[appID]
	if !ok {
		return storage.AppSnapshot{}, storage.ErrNotFound
	}
	return snap, nil
}
func (s *e2ePlatformStore) UpsertSnapshot(_ context.Context, snap storage.AppSnapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshots[snap.AppID] = snap
	return nil
}
func (s *e2ePlatformStore) GetOrCreateSandboxAccount(context.Context, string, string, func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return storage.SandboxAccount{}, storage.ErrNotImplemented
}
func (s *e2ePlatformStore) TouchSandboxAccount(context.Context, string, time.Time) error { return nil }
func (s *e2ePlatformStore) ListStaleSandboxAccounts(context.Context, time.Time) ([]storage.SandboxAccount, error) {
	return nil, nil
}
func (s *e2ePlatformStore) DeleteSandboxAccount(context.Context, string) error { return nil }
func (s *e2ePlatformStore) CreatePersistentSession(ctx context.Context, rec storage.SessionRecord, header store.SessionHeader) (storage.SessionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.sessionMem.Create(ctx, header)
	if err != nil {
		return storage.SessionView{}, err
	}
	_ = st.Close()
	s.sessions[rec.SessionID] = rec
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
func (s *e2ePlatformStore) GetSession(_ context.Context, appID, userID, sessionID string) (storage.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return storage.SessionRecord{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionRecord{}, storage.ErrForbidden
	}
	return rec, nil
}
func (s *e2ePlatformStore) ListSessions(_ context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []storage.SessionRecord
	for _, rec := range s.sessions {
		if rec.AppID == appID && rec.UserID == userID && rec.Status == status {
			matched = append(matched, rec)
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].UpdatedAt.After(matched[j].UpdatedAt) })
	total := len(matched)
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.SessionView{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.SessionView, 0, end-start)
	for _, r := range matched[start:end] {
		u := r.UpdatedAt
		out = append(out, storage.SessionView{
			SessionID: r.SessionID, AgentID: r.AgentID, Title: r.Title, Status: r.Status,
			CreatedAt: r.CreatedAt, UpdatedAt: &u,
		})
	}
	return out, total, nil
}
func (s *e2ePlatformStore) ArchiveSession(_ context.Context, appID, userID, sessionID string, at time.Time) (storage.SessionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return storage.SessionView{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionView{}, storage.ErrForbidden
	}
	rec.Status = storage.SessionStatusArchived
	rec.UpdatedAt = at
	s.sessions[sessionID] = rec
	u := rec.UpdatedAt
	return storage.SessionView{
		SessionID: rec.SessionID, AgentID: rec.AgentID, Title: rec.Title, Status: rec.Status,
		CreatedAt: rec.CreatedAt, UpdatedAt: &u,
	}, nil
}
func (s *e2ePlatformStore) TouchSession(_ context.Context, sessionID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.sessions[sessionID]; ok {
		rec.UpdatedAt = at
		s.sessions[sessionID] = rec
	}
	return nil
}
func (s *e2ePlatformStore) CreateRun(_ context.Context, run storage.RunRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs[run.RunID] = run
	return nil
}
func (s *e2ePlatformStore) FinishRun(_ context.Context, runID string, fin storage.RunFinish) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.runs[runID]
	rec.Status = fin.Status
	rec.StopReason = fin.StopReason
	rec.ErrorMessage = fin.ErrorMessage
	rec.TokenUsage = fin.TokenUsage
	rec.SettledAt = &fin.SettledAt
	s.runs[runID] = rec
	return nil
}
func (s *e2ePlatformStore) ConvergeStaleRuns(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}
func (s *e2ePlatformStore) GetDailyUsage(_ context.Context, appID, statDate string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dailyUsage[appID+"|"+statDate], nil
}
func (s *e2ePlatformStore) AddDailyUsage(_ context.Context, appID, statDate string, delta int64, _ time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := appID + "|" + statDate
	s.dailyUsage[key] += delta
	return s.dailyUsage[key], nil
}
func (s *e2ePlatformStore) AppendUsageLog(_ context.Context, log storage.UsageLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usageLogs = append(s.usageLogs, log)
	return nil
}
func (s *e2ePlatformStore) AppendApprovalLog(_ context.Context, log storage.ApprovalLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.approvalLogs = append(s.approvalLogs, log)
	return nil
}

// 为 ArchiveSession 报错时返回零值，不修改 storage 包。
func (s *e2ePlatformStore) sessionStoreProvider() storage.SessionStoreProvider {
	return e2eSessionStoreProvider{persistent: s.sessionMem}
}

type e2eSessionStoreProvider struct {
	persistent store.Factory
}

func (p e2eSessionStoreProvider) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return memory.NewFactory()
	}
	return p.persistent
}

type e2eControlPlane struct {
	mu       sync.Mutex
	store    *e2ePlatformStore
	runtimes map[string]*runtime.Runtime
	tokenSeq int
}

func (c *e2eControlPlane) CreateApp(ctx context.Context, in registry.CreateAppInput) (registry.CreateAppResult, error) {
	c.mu.Lock()
	c.tokenSeq++
	plain := "magent_app_tok_" + strconv.Itoa(c.tokenSeq)
	c.mu.Unlock()
	now := time.Now().UTC()
	_, err := c.store.CreateApp(ctx, storage.App{
		AppID:           in.AppID,
		Name:            in.Name,
		TokenHash:       auth.HashAppToken(plain),
		ProviderConfigs: in.ProviderConfigs,
		MCPConfigs:      in.MCPConfigs,
		AppPolicy:       in.AppPolicy,
		Status:          storage.AppStatusActive,
		CreatedAt:       now,
		UpdatedAt:       now,
	})
	if err != nil {
		return registry.CreateAppResult{}, err
	}
	return registry.CreateAppResult{
		AppID: in.AppID, Name: in.Name, AppToken: plain, Status: storage.AppStatusActive, CreatedAt: now,
	}, nil
}
func (c *e2eControlPlane) ListApps(context.Context, storage.AppFilter) ([]storage.AppView, int, error) {
	return []storage.AppView{}, 0, nil
}
func (c *e2eControlPlane) PatchApp(context.Context, string, registry.PatchAppInput) (storage.AppView, error) {
	return storage.AppView{}, nil
}
func (c *e2eControlPlane) RotateAppToken(ctx context.Context, appID string) (registry.RotateTokenResult, error) {
	c.mu.Lock()
	c.tokenSeq++
	plain := "magent_app_tok_" + strconv.Itoa(c.tokenSeq)
	c.mu.Unlock()
	now := time.Now().UTC()
	if err := c.store.RotateAppToken(ctx, appID, auth.HashAppToken(plain), now); err != nil {
		return registry.RotateTokenResult{}, err
	}
	return registry.RotateTokenResult{AppID: appID, AppToken: plain, RotatedAt: now}, nil
}
func (c *e2eControlPlane) SyncModels(context.Context) (registry.ModelSyncResult, error) {
	return registry.ModelSyncResult{Providers: map[string]registry.ProviderModelSyncStats{}, SyncedAt: time.Now().UTC()}, nil
}
func (c *e2eControlPlane) ListConfigs(context.Context, string, int, int) ([]storage.AppConfigSummary, *int64, int, error) {
	return []storage.AppConfigSummary{}, nil, 0, nil
}
func (c *e2eControlPlane) CreateConfig(context.Context, string, registry.CreateConfigInput) (registry.ConfigCreateResult, error) {
	return registry.ConfigCreateResult{ID: 1, Name: "v1", ConfigMode: storage.ConfigModeInline, Activated: true, Agents: []string{"assistant"}}, nil
}
func (c *e2eControlPlane) ActivateConfig(context.Context, string, int64) (registry.ActivateConfigResult, error) {
	return registry.ActivateConfigResult{ActiveConfigID: 1, Agents: []string{"assistant"}}, nil
}
func (c *e2eControlPlane) ValidateConfig(context.Context, string, registry.ValidateConfigInput) (registry.ValidateConfigResult, error) {
	return registry.ValidateConfigResult{Valid: true, Agents: []string{"assistant"}}, nil
}
func (c *e2eControlPlane) RuntimeStatus(context.Context, string) (registry.RuntimeStatus, error) {
	return registry.RuntimeStatus{ActiveConfigID: 1, ConfigSource: "live"}, nil
}
func (c *e2eControlPlane) ListAgents(_ context.Context, appID string) ([]registry.AgentSummary, error) {
	c.mu.Lock()
	rt := c.runtimes[appID]
	c.mu.Unlock()
	if rt == nil {
		return nil, registry.ErrNotFound
	}
	return []registry.AgentSummary{{AgentID: "assistant", Provider: "openai", Model: "m1", Ready: true}}, nil
}
func (c *e2eControlPlane) ListSkills(context.Context, string) ([]registry.SkillSummary, error) {
	return []registry.SkillSummary{}, nil
}
func (c *e2eControlPlane) ListTools(context.Context, string) ([]registry.ToolSummary, error) {
	return []registry.ToolSummary{{Name: "refund", Scope: "private", Source: "mcp"}}, nil
}
func (c *e2eControlPlane) Ready(context.Context) error { return nil }
func (c *e2eControlPlane) lookupByTokenHash(ctx context.Context, hash string) (auth.AppRecord, bool, error) {
	app, err := c.store.GetAppByTokenHash(ctx, hash)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return auth.AppRecord{}, false, nil
		}
		return auth.AppRecord{}, false, err
	}
	return auth.AppRecord{AppID: app.AppID, Active: app.Status == storage.AppStatusActive}, true, nil
}

type e2eProvider struct {
	models []*ai.Model
	fn     func(ctx context.Context, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink)
}

func (p *e2eProvider) ID() ai.ProviderID          { return "openai" }
func (p *e2eProvider) Name() string               { return "openai" }
func (p *e2eProvider) BaseURL() string            { return "" }
func (p *e2eProvider) Headers() map[string]string { return nil }
func (p *e2eProvider) ChatModels() []*ai.Model    { return p.models }

func (p *e2eProvider) Stream(model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	streamCtx, cancel := context.WithCancel(ctx)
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
		p.fn(streamCtx, model, req, sink)
	}()
	return stream
}

func (p *e2eProvider) StreamSimple(model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.Stream(model, req, opts)
}

type e2eTool struct {
	decl ai.Tool
	exec func(context.Context, agent.ToolCall) (agent.ToolResult, error)
}

func (t *e2eTool) Declaration() ai.Tool { return t.decl }
func (t *e2eTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	return t.exec(ctx, call)
}

type parsedSSEFrame struct {
	ID    int64
	Event string
	Data  string
}

type sseStreamReader struct {
	sc *bufio.Scanner
}

func newSSEStreamReader(r io.Reader) *sseStreamReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	return &sseStreamReader{sc: sc}
}

func (r *sseStreamReader) Next() (parsedSSEFrame, bool, error) {
	var cur parsedSSEFrame
	for r.sc.Scan() {
		line := r.sc.Text()
		switch {
		case line == "":
			if cur.Event != "" {
				return cur, true, nil
			}
		case strings.HasPrefix(line, ":"):
			// 心跳注释帧不计入业务帧。
		case strings.HasPrefix(line, "id: "):
			id, err := strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64)
			if err != nil {
				return parsedSSEFrame{}, false, fmt.Errorf("invalid SSE id %q: %w", line, err)
			}
			cur.ID = id
		case strings.HasPrefix(line, "event: "):
			cur.Event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.Data = strings.TrimPrefix(line, "data: ")
		}
	}
	if err := r.sc.Err(); err != nil {
		return parsedSSEFrame{}, false, err
	}
	return parsedSSEFrame{}, false, nil
}

func readAllSSEFrames(r io.Reader) ([]parsedSSEFrame, error) {
	reader := newSSEStreamReader(r)
	var out []parsedSSEFrame
	for {
		f, ok, err := reader.Next()
		if err != nil {
			return out, err
		}
		if !ok {
			return out, nil
		}
		out = append(out, f)
	}
}

func readSSEFrames(t *testing.T, r io.Reader) []parsedSSEFrame {
	t.Helper()
	frames, err := readAllSSEFrames(r)
	if err != nil {
		t.Fatalf("scan SSE failed: %v", err)
	}
	return frames
}

// TestHTTPAPIAndSessionServiceEndToEnd 覆盖 Phase A 完整 HTTP/SSE 链路：
// 1) App 入驻与令牌轮换；2) 会话 CRUD 与归档限制；3) POST /v1/runs 与 POST /v1/sessions/:id/runs 流式输出；
// 4) 高风险工具在线审批（放行/重复提交 409）；5) 环形缓冲游标续接与 410 快照对齐；6) /steer 与 /abort。
func TestHTTPAPIAndSessionServiceEndToEnd(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const adminSecret = "e2e-admin-secret"
	st := newE2EPlatformStore()
	cfg := config.Default()
	cfg.Limits.RunEventBufferSize = 4 // 小环形缓冲以确定性触发 410 cursor_expired
	cfg.Limits.ApprovalTimeout = 5 * time.Second
	cfg.Limits.SSEHeartbeatInterval = 50 * time.Millisecond

	ctrl := &e2eControlPlane{
		store:    st,
		runtimes: make(map[string]*runtime.Runtime),
	}

	svc := service.NewSessionService(service.ServiceDependencies{
		RootCtx:      context.Background(),
		Config:       cfg,
		Store:        st,
		SessionStore: st.sessionStoreProvider(),
		GetRuntime: func(appID string) (*runtime.Runtime, error) {
			ctrl.mu.Lock()
			rt := ctrl.runtimes[appID]
			ctrl.mu.Unlock()
			if rt == nil {
				return nil, registry.ErrNotFound
			}
			return rt, nil
		},
		CheckAgentReady: func(context.Context, string, string) error { return nil },
	})

	steerBlock := make(chan struct{})
	abortEntered := make(chan struct{})
	overflowHold := make(chan struct{})
	overflowReady := make(chan struct{})
	overflowDeltaAck := make(chan struct{}, 16)

	provider := &e2eProvider{
		models: []*ai.Model{
			{
				BaseModel:     ai.BaseModel{ID: "m1", Name: "m1", API: ai.APIOpenAICompletions, Provider: "openai"},
				ContextWindow: 4096,
				MaxTokens:     512,
			},
		},
		fn: func(ctx context.Context, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			lastUser := ""
			hasToolResult := false
			for _, m := range req.Messages {
				if um, ok := m.(*ai.UserMessage); ok {
					for _, c := range um.Content {
						if tc, ok := c.(ai.TextContent); ok {
							lastUser = tc.Text
						}
					}
				}
				if _, ok := m.(*ai.ToolResultMessage); ok {
					hasToolResult = true
				}
			}

			switch {
			case strings.Contains(lastUser, "need-approval") && !hasToolResult:
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.ToolCall{ID: "call_refund_1", Name: "refund", Arguments: json.RawMessage(`{"order_id":"ord-1"}`)}},
					StopReason: ai.StopReasonToolUse,
					Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
				})
			case strings.Contains(lastUser, "need-approval") && hasToolResult:
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "refund completed"}},
					StopReason: ai.StopReasonStop,
					Usage:      ai.Usage{Input: 12, Output: 6, Total: 18},
				})
			case strings.Contains(lastUser, "overflow-cursor"):
				sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
				sink.Send(ai.TextStartEvent{Index: 0})
				var acc strings.Builder
				for i := 0; i < 6; i++ {
					tok := "chunk-" + strconv.Itoa(i) + " "
					acc.WriteString(tok)
					sink.Send(ai.TextDeltaEvent{Index: 0, Delta: tok})
					select {
					case <-overflowDeltaAck:
					case <-ctx.Done():
						return
					}
				}
				close(overflowReady)
				select {
				case <-overflowHold:
				case <-ctx.Done():
					return
				}
				sink.Send(ai.TextEndEvent{Index: 0, Content: acc.String() + "done"})
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: acc.String() + "done"}},
					StopReason: ai.StopReasonStop,
				})
			case strings.Contains(lastUser, "abort-me"):
				close(abortEntered)
				<-ctx.Done()
				sink.Fail(&ai.AssistantMessage{
					Provider:     model.Provider,
					Model:        model.ID,
					StopReason:   ai.StopReasonAborted,
					ErrorMessage: "aborted",
				}, ctx.Err())
			case strings.Contains(lastUser, "steer-wait"):
				select {
				case <-steerBlock:
				case <-ctx.Done():
					return
				}
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "before-steer"}},
					StopReason: ai.StopReasonStop,
				})
			default:
				sink.Send(ai.StreamStartEvent{})
				sink.Send(ai.TextStartEvent{Index: 0})
				sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "hello "})
				sink.Send(ai.TextEndEvent{Index: 0, Content: "hello world"})
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "hello world"}},
					StopReason: ai.StopReasonStop,
					Usage:      ai.Usage{Input: 5, Output: 3, Total: 8},
				})
			}
		},
	}

	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
	refundTool := &e2eTool{
		decl: ai.Tool{
			Name:        "refund",
			Description: "refund order",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"]}`),
		},
		exec: func(context.Context, agent.ToolCall) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "refunded ord-1"}}}, nil
		},
	}
	rt, err := runtime.New(runtime.Config{
		Models: models,
		Tools:  []agent.Tool{refundTool},
		Profiles: []runtime.AgentProfile{
			{
				Name:     "assistant",
				Provider: "openai",
				Model:    "m1",
				Tools:    []string{"refund"},
				Approval: &runtime.ApprovalPolicy{
					Default: runtime.ApprovalAllow,
					Rules:   map[string]runtime.ApprovalAction{"refund": runtime.ApprovalAsk},
				},
			},
		},
		PromptHandler: svc.PromptHandler(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	ctrl.runtimes["app-e2e"] = rt

	handler := httpapi.NewHandler(httpapi.Dependencies{
		Control:              ctrl,
		Sessions:             svc,
		AdminToken:           adminSecret,
		AppLookup:            ctrl.lookupByTokenHash,
		SSEHeartbeatInterval: 50 * time.Millisecond,
	})
	ts := httptest.NewServer(handler)
	defer ts.Close()

	doReqErr := func(method, path, body string, hdrs map[string]string) (*http.Response, error) {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			return nil, err
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		return http.DefaultClient.Do(req)
	}
	doReq := func(method, path, body string, hdrs map[string]string) *http.Response {
		t.Helper()
		resp, err := doReqErr(method, path, body, hdrs)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. 开通业务线并轮换令牌：旧令牌立即 401，新令牌生效。
	resp := doReq(http.MethodPost, "/admin/v1/apps", `{"app_id":"app-e2e","name":"E2E","allowed_models":["openai/m1"],"max_qps":100,"max_concurrent_runs":20,"max_user_concurrent_runs":5}`, map[string]string{
		auth.HeaderAdminToken: adminSecret,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create app status=%d", resp.StatusCode)
	}
	var createdApp registry.CreateAppResult
	if err := json.NewDecoder(resp.Body).Decode(&createdApp); err != nil {
		t.Fatalf("decode create app failed: %v", err)
	}
	_ = resp.Body.Close()
	oldToken := createdApp.AppToken

	resp = doReq(http.MethodPost, "/admin/v1/apps/app-e2e/rotate-token", "", map[string]string{
		auth.HeaderAdminToken: adminSecret,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rotate token status=%d", resp.StatusCode)
	}
	var rotated registry.RotateTokenResult
	if err := json.NewDecoder(resp.Body).Decode(&rotated); err != nil {
		t.Fatalf("decode rotate token failed: %v", err)
	}
	_ = resp.Body.Close()
	appToken := rotated.AppToken

	resp = doReq(http.MethodGet, "/v1/agents", "", map[string]string{auth.HeaderAuthorization: "Bearer " + oldToken})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old token should be 401, got %d", resp.StatusCode)
	}

	userHdrs := map[string]string{
		auth.HeaderAuthorization: "Bearer " + appToken,
		auth.HeaderUserID:        "user-e2e",
	}

	// 2. 单轮直达 POST /v1/runs（ephemeral: true）：返回必返响应头与流式帧，结束后历史查询返回 404。
	resp = doReq(http.MethodPost, "/v1/runs", `{"agent_id":"assistant","ephemeral":true,"input":{"text":"hi"}}`, userHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ephemeral POST /v1/runs status=%d", resp.StatusCode)
	}
	ephSessID := resp.Header.Get(httpapi.HeaderSessionID)
	ephRunID := resp.Header.Get(httpapi.HeaderRunID)
	if ephSessID == "" || ephRunID == "" || resp.Header.Get(auth.HeaderTraceID) == "" {
		t.Fatalf("missing SSE response headers: %+v", resp.Header)
	}
	frames := readSSEFrames(t, resp.Body)
	_ = resp.Body.Close()
	if len(frames) == 0 || frames[len(frames)-1].Event != "run_settled" {
		t.Fatalf("expected run_settled last frame, got %+v", frames)
	}
	resp = doReq(http.MethodGet, "/v1/sessions/"+ephSessID+"/messages", "", userHdrs)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ephemeral history after settle status=%d, want 404", resp.StatusCode)
	}

	// 3. 创建持久化会话 + 审批交互（approval_required -> allow:true -> tool_start -> tool_end -> run_settled）。
	resp = doReq(http.MethodPost, "/v1/sessions", `{"agent_id":"assistant","title":"order"}`, userHdrs)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session status=%d", resp.StatusCode)
	}
	var createdSess map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&createdSess); err != nil {
		t.Fatalf("decode create session failed: %v", err)
	}
	_ = resp.Body.Close()
	if _, hasUpdated := createdSess["updated_at"]; hasUpdated {
		t.Fatalf("POST /v1/sessions must not include updated_at: %v", createdSess)
	}
	sessID := createdSess["session_id"].(string)

	runResp := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"need-approval"}}`, userHdrs)
	if runResp.StatusCode != http.StatusOK {
		t.Fatalf("start session run status=%d", runResp.StatusCode)
	}
	approvalRunID := runResp.Header.Get(httpapi.HeaderRunID)

	// 在子协程中等待 approval_required 并通过 HTTP 提交审批（禁止在子协程调用 t.Fatal）。
	approvalDone := make(chan struct{})
	go func() {
		defer close(approvalDone)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			r, err := doReqErr(http.MethodGet, "/v1/sessions/"+sessID, "", userHdrs)
			if err != nil {
				t.Errorf("poll session snapshot failed: %v", err)
				return
			}
			var snap service.SessionSnapshot
			decodeErr := json.NewDecoder(r.Body).Decode(&snap)
			_ = r.Body.Close()
			if decodeErr != nil {
				t.Errorf("decode session snapshot failed: %v", decodeErr)
				return
			}
			if len(snap.PendingApprovals) == 1 {
				// 先测缺 allow 返 400
				bad, err := doReqErr(http.MethodPost, "/v1/sessions/"+sessID+"/runs/"+approvalRunID+"/approvals/call_refund_1", `{"reason":"no allow"}`, userHdrs)
				if err != nil {
					t.Errorf("missing allow request failed: %v", err)
					return
				}
				_ = bad.Body.Close()
				if bad.StatusCode != http.StatusBadRequest {
					t.Errorf("missing allow status=%d, want 400", bad.StatusCode)
				}
				// 提交放行 200
				okResp, err := doReqErr(http.MethodPost, "/v1/sessions/"+sessID+"/runs/"+approvalRunID+"/approvals/call_refund_1", `{"allow":true,"reason":"confirmed"}`, userHdrs)
				if err != nil {
					t.Errorf("approve request failed: %v", err)
					return
				}
				_ = okResp.Body.Close()
				if okResp.StatusCode != http.StatusOK {
					t.Errorf("approve status=%d, want 200", okResp.StatusCode)
				}
				// 重复提交应返回 409（approval_already_resolved 或 run_not_active）
				dup, err := doReqErr(http.MethodPost, "/v1/sessions/"+sessID+"/runs/"+approvalRunID+"/approvals/call_refund_1", `{"allow":false}`, userHdrs)
				if err != nil {
					t.Errorf("duplicate approve request failed: %v", err)
					return
				}
				_ = dup.Body.Close()
				if dup.StatusCode != http.StatusConflict {
					t.Errorf("duplicate approve status=%d, want 409", dup.StatusCode)
				}
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Errorf("timed out waiting for pending approval")
	}()

	appFrames := readSSEFrames(t, runResp.Body)
	_ = runResp.Body.Close()
	<-approvalDone

	var evOrder []string
	for _, f := range appFrames {
		evOrder = append(evOrder, f.Event)
	}
	orderStr := strings.Join(evOrder, ",")
	if !strings.Contains(orderStr, "approval_required,tool_start,tool_end") || evOrder[len(evOrder)-1] != "run_settled" {
		t.Fatalf("unexpected approval SSE order: %v", evOrder)
	}

	// 4. 环形缓冲溢出 -> 410 cursor_expired -> 快照对齐 -> 使用最新 last_event_id 重连续流。
	var closeOverflowOnce sync.Once
	releaseOverflow := func() { closeOverflowOnce.Do(func() { close(overflowHold) }) }
	t.Cleanup(releaseOverflow)

	ovResp := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"overflow-cursor"}}`, userHdrs)
	ovRunID := ovResp.Header.Get(httpapi.HeaderRunID)

	// 在后台消费主 SSE 流，每收到一帧 message_delta 就确认给 Mock Provider 产生下一独立帧。
	ovReaderDone := make(chan struct{})
	go func() {
		defer close(ovReaderDone)
		defer func() { _ = ovResp.Body.Close() }()
		sc := bufio.NewScanner(ovResp.Body)
		for sc.Scan() {
			if sc.Text() == "event: message_delta" {
				select {
				case overflowDeltaAck <- struct{}{}:
				default:
				}
			}
		}
	}()
	<-overflowReady

	// 旧游标 1 已被容量为 4 的环形缓冲淘汰，返回 410 cursor_expired。
	expResp := doReq(http.MethodGet, "/v1/sessions/"+sessID+"/events?run_id="+ovRunID+"&after_event_id=1", "", userHdrs)
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusGone {
		t.Fatalf("expired cursor status=%d, want 410", expResp.StatusCode)
	}

	// 拉取快照获取最新 last_event_id，用该游标重连并放行完成。
	var ovSnap service.SessionSnapshot
	snapResp := doReq(http.MethodGet, "/v1/sessions/"+sessID, "", userHdrs)
	if err := json.NewDecoder(snapResp.Body).Decode(&ovSnap); err != nil {
		t.Fatalf("decode snapshot failed: %v", err)
	}
	_ = snapResp.Body.Close()

	reconnResp := doReq(http.MethodGet, "/v1/sessions/"+sessID+"/events?run_id="+ovRunID+"&after_event_id="+strconv.FormatInt(ovSnap.LastEventID, 10), "", userHdrs)
	if reconnResp.StatusCode != http.StatusOK {
		_ = reconnResp.Body.Close()
		t.Fatalf("reconnect after snapshot status=%d, want 200", reconnResp.StatusCode)
	}
	releaseOverflow()
	reconnFrames := readSSEFrames(t, reconnResp.Body)
	_ = reconnResp.Body.Close()
	<-ovReaderDone
	if len(reconnFrames) == 0 || reconnFrames[len(reconnFrames)-1].Event != "run_settled" {
		t.Fatalf("expected reconnected stream to end with run_settled, got %+v", reconnFrames)
	}

	// 5. 运行中 /steer 与 /abort（为 steerBlock 挂 Cleanup 防止失败提前退出卡死 ts.Close）。
	var closeSteerOnce sync.Once
	releaseSteer := func() { closeSteerOnce.Do(func() { close(steerBlock) }) }
	t.Cleanup(releaseSteer)

	steerResp := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"steer-wait"}}`, userHdrs)
	stRes := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/steer", `{"input":{"text":"pivot"}}`, userHdrs)
	_ = stRes.Body.Close()
	if stRes.StatusCode != http.StatusOK {
		_ = steerResp.Body.Close()
		t.Fatalf("steer status=%d, want 200", stRes.StatusCode)
	}
	releaseSteer()
	steerFrames := readSSEFrames(t, steerResp.Body)
	_ = steerResp.Body.Close()
	if len(steerFrames) == 0 || steerFrames[len(steerFrames)-1].Event != "run_settled" {
		t.Fatalf("expected steer stream to end with run_settled, got %+v", steerFrames)
	}

	abortStream := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"abort-me"}}`, userHdrs)
	<-abortEntered
	abRes := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/abort", "", userHdrs)
	_ = abRes.Body.Close()
	if abRes.StatusCode != http.StatusOK {
		t.Fatalf("abort status=%d, want 200", abRes.StatusCode)
	}
	abortFrames := readSSEFrames(t, abortStream.Body)
	_ = abortStream.Body.Close()
	if len(abortFrames) == 0 || !strings.Contains(abortFrames[len(abortFrames)-1].Data, `"status":"aborted"`) {
		t.Fatalf("expected aborted run_settled, got %+v", abortFrames)
	}

	// 6. 归档会话（返回裁剪后的 session_id + status），归档后禁止再发起 /runs（409）。
	delResp := doReq(http.MethodDelete, "/v1/sessions/"+sessID, "", userHdrs)
	var delBody map[string]any
	if err := json.NewDecoder(delResp.Body).Decode(&delBody); err != nil {
		t.Fatalf("decode delete session failed: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK || len(delBody) != 2 || delBody["status"] != "archived" {
		t.Fatalf("delete session status=%d body=%v", delResp.StatusCode, delBody)
	}
	afterDel := doReq(http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"after archive"}}`, userHdrs)
	_ = afterDel.Body.Close()
	if afterDel.StatusCode != http.StatusConflict {
		t.Fatalf("run on archived session status=%d, want 409", afterDel.StatusCode)
	}
}
