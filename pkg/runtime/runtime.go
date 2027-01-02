// Package runtime 为可选组装层，负责 Profile 加载、工具与技能注册以及 session.Options 自动装配。
package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime/mcp"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var (
	ErrInvalidConfig        = errors.New("runtime: invalid config")
	ErrStoreFactoryRequired = errors.New("runtime: store factory is required")
	ErrProfileNotFound      = errors.New("runtime: profile not found")
	ErrProfileRequired      = errors.New("runtime: profile required")
	ErrProfileMismatch      = errors.New("runtime: profile mismatch")
	ErrDuplicateProfile     = errors.New("runtime: duplicate profile")
	ErrDuplicateTool        = errors.New("runtime: duplicate tool")
	ErrUnknownTool          = errors.New("runtime: unknown tool")
	ErrUnknownSkill         = errors.New("runtime: unknown skill")
	ErrUnknownModel         = errors.New("runtime: unknown model")
)

// OpenOption 允许在 OpenSession 时按需覆盖装配出的 session.Options。
type OpenOption func(*session.Options)

type basePromptOverride struct {
	prompt string
}

func (b *basePromptOverride) Build(_ context.Context, _ session.SystemPromptState) (session.SystemPrompt, error) {
	return session.SystemPrompt{Text: b.prompt}, nil
}

type extraPromptBuilder struct {
	base  session.SystemPromptBuilder
	extra string
}

func (e *extraPromptBuilder) Build(ctx context.Context, state session.SystemPromptState) (session.SystemPrompt, error) {
	if err := ctx.Err(); err != nil {
		return session.SystemPrompt{}, err
	}
	var sp session.SystemPrompt
	if e.base != nil {
		var err error
		sp, err = e.base.Build(ctx, state)
		if err != nil {
			return session.SystemPrompt{}, err
		}
	}
	if sp.Text != "" {
		sp.Text += "\n\n" + e.extra
	} else {
		sp.Text = e.extra
	}
	return sp, nil
}

// WithSystemPrompt 覆盖 Profile 的基础系统提示词，并保留该 Profile 的技能索引目录。
func WithSystemPrompt(prompt string) OpenOption {
	return func(o *session.Options) {
		o.SystemPromptBuilder = &basePromptOverride{prompt: prompt}
	}
}

// WithExtraSystemPrompt 在当前 SystemPromptBuilder 的文本末尾追加额外提示词。
func WithExtraSystemPrompt(extra string) OpenOption {
	return func(o *session.Options) {
		if strings.TrimSpace(extra) == "" {
			return
		}
		o.SystemPromptBuilder = &extraPromptBuilder{
			base:  o.SystemPromptBuilder,
			extra: extra,
		}
	}
}

type promptHandlerOverride struct {
	handler ApprovalPromptHandler
}

func (p *promptHandlerOverride) Approve(_ context.Context, _ session.ApprovalRequest) (session.Approval, error) {
	return session.Approval{Allow: false, Reason: "unresolved prompt handler override"}, nil
}

// WithPromptHandler 为单次打开的会话注入宿主审批回调；仅在 Profile 配置了 Approval 策略时生效。
func WithPromptHandler(handler ApprovalPromptHandler) OpenOption {
	return func(o *session.Options) {
		o.Approver = &promptHandlerOverride{handler: handler}
	}
}

// Config 定义初始化 Runtime 所需的模型目录、工具池、Profile 与技能注册表。
type Config struct {
	Models            *ai.Models
	DefaultProvider   ai.ProviderID
	DefaultModel      ai.ModelID
	Tools             []agent.Tool
	ProfileDirs       []string
	Profiles          []AgentProfile
	Skills            SkillRegistry
	OffloadStore      session.OffloadStore
	AppID             string
	WorkspaceProvider WorkspaceProvider
	WorkspaceMounts   []WorkspaceMount
	SkillSandboxDir   string // 沙箱内只读技能根目录（如 /skills 或 /official），为空时不向 load_skill 附加路径提示
	LazyWorkspace     bool
	PromptHandler     ApprovalPromptHandler
	GetAPIKey         func(ctx context.Context, provider ai.ProviderID) (string, error)
	Host              session.Host
	StoreFactory      store.Factory
	MCPServers        map[string]mcp.ServerConfig

	newMCPManager func(ctx context.Context, servers map[string]mcp.ServerConfig, opts mcp.ManagerOptions) (*mcp.Manager, error)
}

type workspaceUserKey struct{}

// WithWorkspaceUser 在上下文中附带当前租户用户标识，供 Sandbox 打开工作区时透传到 WorkspaceOpenRequest.UserID。
func WithWorkspaceUser(ctx context.Context, userID string) context.Context {
	return context.WithValue(ctx, workspaceUserKey{}, strings.TrimSpace(userID))
}

func workspaceUserFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(workspaceUserKey{}).(string)
	return v
}

type compiledProfile struct {
	profile      *AgentProfile
	model        *ai.Model
	tools        []agent.Tool
	loadSkill    agent.Tool
	skillIndex   string
	skillMetas   []SkillMeta
	approver     session.Approver
	systemPrompt string
}

type trackedSession struct {
	id          uint64
	sess        *session.Session
	profileName string
	extraTools  []agent.Tool
}

type trackedStore struct {
	store.Store
	onClose func()
}

func (s *trackedStore) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	return s.Store.Close()
}

// Runtime 是启动期资源校验与会话装配的统一门面。
type Runtime struct {
	models   *ai.Models
	tools    *ToolRegistry
	skills   SkillRegistry
	profiles map[string]*AgentProfile
	order    []string
	compiled map[string]*compiledProfile
	cfg      Config

	mu         sync.RWMutex
	closed     bool
	nextSessID uint64
	sessions   map[uint64]*trackedSession
}

// New 构建 ToolRegistry、校验模型/工具/技能/审批交叉配置并编译所有 Profile。
func New(cfg Config) (*Runtime, error) {
	return NewWithContext(context.Background(), cfg)
}

// NewWithContext 使用外部上下文控制 MCP 启动握手超时并初始化 Runtime。
func NewWithContext(ctx context.Context, cfg Config) (*Runtime, error) {
	if cfg.Models == nil {
		return nil, fmt.Errorf("%w: Models is required", ErrInvalidConfig)
	}
	toolReg, err := NewToolRegistry(cfg.Tools...)
	if err != nil {
		return nil, err
	}
	if err := validateNoReservedTools(cfg.Tools, nil); err != nil {
		return nil, err
	}

	all := make([]AgentProfile, 0, len(cfg.Profiles))
	for _, dir := range cfg.ProfileDirs {
		loaded, err := LoadProfilesFromDir(dir)
		if err != nil {
			return nil, err
		}
		all = append(all, loaded...)
	}
	all = append(all, cfg.Profiles...)

	cfgCopy := cfg
	cfgCopy.WorkspaceMounts = slices.Clone(cfg.WorkspaceMounts)
	cfgCopy.SkillSandboxDir = strings.TrimRight(strings.TrimSpace(cfg.SkillSandboxDir), "/")
	r := &Runtime{
		models:   cfg.Models,
		tools:    toolReg,
		skills:   cfg.Skills,
		profiles: make(map[string]*AgentProfile, len(all)),
		compiled: make(map[string]*compiledProfile, len(all)),
		cfg:      cfgCopy,
		sessions: make(map[uint64]*trackedSession),
	}

	if len(cfg.MCPServers) > 0 {
		newMgr := cfg.newMCPManager
		if newMgr == nil {
			newMgr = mcp.NewManager
		}
		mgr, err := newMgr(ctx, cfg.MCPServers, mcp.ManagerOptions{
			OnToolsChanged: r.onMCPToolsChanged,
		})
		if err != nil {
			return nil, err
		}
		r.tools.attachDynamicSource(mgr)
	}

	for i := range all {
		profile := cloneProfile(&all[i])
		if strings.TrimSpace(profile.Name) == "" {
			_ = r.Close(context.Background())
			return nil, fmt.Errorf("%w: profile name is required", ErrInvalidConfig)
		}
		if _, exists := r.profiles[profile.Name]; exists {
			_ = r.Close(context.Background())
			return nil, fmt.Errorf("%w: %s", ErrDuplicateProfile, profile.Name)
		}
		cp, err := r.compileProfile(profile)
		if err != nil {
			_ = r.Close(context.Background())
			return nil, err
		}
		r.profiles[profile.Name] = profile
		r.compiled[profile.Name] = cp
		r.order = append(r.order, profile.Name)
	}
	return r, nil
}

func (r *Runtime) compileProfile(profile *AgentProfile) (*compiledProfile, error) {
	if profile.Approval != nil {
		if err := profile.Approval.Validate(); err != nil {
			return nil, err
		}
	}
	if profile.Provider == "" {
		profile.Provider = r.cfg.DefaultProvider
	}
	if profile.Model == "" {
		profile.Model = r.cfg.DefaultModel
	}
	model, ok := r.models.ChatModel(profile.Provider, profile.Model)
	if !ok || model == nil {
		return nil, fmt.Errorf("%w: %s/%s (register via built-in catalog or ai.Models.Register)", ErrUnknownModel, profile.Provider, profile.Model)
	}
	if !validThinkingLevel(profile.ThinkingLevel) {
		return nil, fmt.Errorf("%w: invalid thinking level %q", ErrInvalidConfig, profile.ThinkingLevel)
	}
	if !ai.ValidCacheRetention(profile.CacheRetention) {
		return nil, fmt.Errorf("%w: invalid cache retention %q", ErrInvalidConfig, profile.CacheRetention)
	}
	if profile.MaxTurns < 0 || profile.MaxToolCalls < 0 {
		return nil, fmt.Errorf("%w: negative limit for profile %q", ErrInvalidConfig, profile.Name)
	}
	if profile.MaxRepeatedToolCalls == 1 {
		return nil, fmt.Errorf("%w: maxRepeatedToolCalls must not be 1 for profile %q", ErrInvalidConfig, profile.Name)
	}
	if profile.Compaction != nil && (profile.Compaction.ReserveTokens < 0 || profile.Compaction.KeepRecentTokens < 0) {
		return nil, fmt.Errorf("%w: negative compaction token count", ErrInvalidConfig)
	}
	if profile.Retry != nil {
		if profile.Retry.MaxTransportRetries != nil && *profile.Retry.MaxTransportRetries < 0 {
			return nil, fmt.Errorf("%w: negative retry count", ErrInvalidConfig)
		}
		if profile.Retry.MaxRunRetries != nil && *profile.Retry.MaxRunRetries < 0 {
			return nil, fmt.Errorf("%w: negative retry count", ErrInvalidConfig)
		}
	}
	switch profile.ToolExecution {
	case "", agent.ExecParallel, agent.ExecSequential:
	default:
		return nil, fmt.Errorf("%w: invalid tool execution mode %q", ErrInvalidConfig, profile.ToolExecution)
	}
	if profile.Sandbox && r.cfg.WorkspaceProvider == nil {
		return nil, fmt.Errorf("%w: profile %q enables sandbox but WorkspaceProvider is nil", ErrInvalidConfig, profile.Name)
	}
	tools, err := r.resolveProfileTools(profile.Tools, nil)
	if err != nil {
		return nil, err
	}
	if profile.Sandbox {
		if err := validateNoSandboxToolConflict(tools); err != nil {
			return nil, err
		}
	}
	var skillIndex string
	var skillMetas []SkillMeta
	var loadTool agent.Tool
	if len(profile.Skills) > 0 {
		if r.skills == nil {
			return nil, fmt.Errorf("%w: profile %q requires skills but Skills registry is nil", ErrInvalidConfig, profile.Name)
		}
		skillBaseDir := ""
		if profile.Sandbox {
			skillBaseDir = r.cfg.SkillSandboxDir
		}
		index, metas, lt, err := prepareSkillsWithBaseDir(context.Background(), r.skills, profile.Skills, skillBaseDir)
		if err != nil {
			return nil, err
		}
		skillIndex = index
		skillMetas = metas
		loadTool = lt
		if loadTool != nil {
			tools = append(tools, loadTool)
		}
	}
	var approver session.Approver
	if profile.Approval != nil {
		approver, err = profile.Approval.buildApprover(r.cfg.PromptHandler)
		if err != nil {
			return nil, err
		}
	}
	prompt := appendSkillIndex(profile.SystemPrompt, skillIndex)
	return &compiledProfile{
		profile:      profile,
		model:        ai.CloneModel(model),
		tools:        tools,
		loadSkill:    loadTool,
		skillIndex:   skillIndex,
		skillMetas:   skillMetas,
		approver:     approver,
		systemPrompt: prompt,
	}, nil
}

func validThinkingLevel(level ai.ThinkingLevel) bool {
	switch level {
	case "", ai.ThinkingOff, ai.ThinkingMinimal, ai.ThinkingLow, ai.ThinkingMedium,
		ai.ThinkingHigh, ai.ThinkingXHigh, ai.ThinkingMax:
		return true
	default:
		return false
	}
}

// SessionCreateOptions 配置 CreateSession 生成的会话头部信息。
type SessionCreateOptions struct {
	ID            string // 为空自动生成
	Cwd           string // 为空取当前工作目录
	ParentSession string
}

// CreateSession 通过配置的 StoreFactory 创建会话并按 Profile 打开。
func (r *Runtime) CreateSession(ctx context.Context, profileName string, opts SessionCreateOptions, overrides ...OpenOption) (*session.Session, error) {
	if r.cfg.StoreFactory == nil {
		return nil, ErrStoreFactoryRequired
	}
	if _, ok := r.compiled[profileName]; !ok {
		return nil, fmt.Errorf("%w: %s", ErrProfileNotFound, profileName)
	}
	cwd := strings.TrimSpace(opts.Cwd)
	if cwd == "" {
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			return nil, err
		}
	}
	id := strings.TrimSpace(opts.ID)
	if id == "" {
		id = strconv.FormatInt(time.Now().UnixMilli(), 36) + "-" + rand.Text()[:4]
	}
	header := store.SessionHeader{
		Version:       store.CurrentVersion,
		ID:            id,
		Cwd:           cwd,
		CreatedAt:     time.Now(),
		ParentSession: opts.ParentSession,
		Profile:       profileName,
	}
	st, err := r.cfg.StoreFactory.Create(ctx, header)
	if err != nil {
		return nil, err
	}
	s, err := r.OpenSession(ctx, st, profileName, overrides...)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	return s, nil
}

// OpenSessionByID 通过配置的 StoreFactory 按 sessionID 打开并装配会话。
func (r *Runtime) OpenSessionByID(ctx context.Context, sessionID, profileName string, overrides ...OpenOption) (*session.Session, error) {
	if r.cfg.StoreFactory == nil {
		return nil, ErrStoreFactoryRequired
	}
	st, err := r.cfg.StoreFactory.Open(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	s, err := r.OpenSession(ctx, st, profileName, overrides...)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	return s, nil
}

// OpenSession 根据 Profile 或已有 SessionHeader.Profile 打开并装配会话。
func (r *Runtime) OpenSession(ctx context.Context, st store.Store, profileName string, overrides ...OpenOption) (*session.Session, error) {
	if st == nil {
		return nil, fmt.Errorf("%w: nil store", ErrInvalidConfig)
	}
	header, err := st.Header(ctx)
	if err != nil {
		return nil, err
	}
	requested := strings.TrimSpace(profileName)
	fromHeader := strings.TrimSpace(header.Profile)
	switch {
	case requested == "" && fromHeader == "":
		return nil, ErrProfileRequired
	case requested == "":
		requested = fromHeader
	case fromHeader != "" && requested != fromHeader:
		return nil, fmt.Errorf("%w: requested %q, header %q", ErrProfileMismatch, requested, fromHeader)
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return nil, fmt.Errorf("%w: runtime is closed", ErrInvalidConfig)
	}
	cp, ok := r.compiled[requested]
	if !ok {
		r.mu.RUnlock()
		return nil, fmt.Errorf("%w: %s", ErrProfileNotFound, requested)
	}
	p := cp.profile
	baseTools := slices.Clone(cp.tools)
	baseLoadSkill := cp.loadSkill
	model := ai.CloneModel(cp.model)
	systemPrompt := cp.systemPrompt
	skillIndex := cp.skillIndex
	approver := cp.approver
	r.mu.RUnlock()

	streamDefaults := agent.StreamDefaults{
		Generation: ai.GenerationOptions{
			MaxTokens:      p.MaxTokens,
			SamplingParams: cloneRawMap(p.SamplingParams),
		},
		Cache: ai.CacheOptions{
			Retention: p.CacheRetention,
		},
	}
	if p.Temperature != nil {
		v := *p.Temperature
		streamDefaults.Generation.Temperature = &v
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: runtime is closed", ErrInvalidConfig)
	}
	r.nextSessID++
	sessID := r.nextSessID
	r.mu.Unlock()

	var sessionWS Workspace
	wrappedStore := &trackedStore{
		Store: st,
		onClose: func() {
			r.unregisterSession(sessID)
			if sessionWS != nil {
				_ = sessionWS.Close()
			}
		},
	}

	opts := session.Options{
		Models:               r.models,
		Model:                model,
		Store:                wrappedStore,
		ThinkingLevel:        p.ThinkingLevel,
		Tools:                slices.Clone(baseTools),
		SystemPromptBuilder:  session.StaticSystemPrompt(systemPrompt),
		Compaction:           p.Compaction,
		Retry:                p.Retry,
		Approver:             approver,
		StreamDefaults:       streamDefaults,
		GetAPIKey:            r.cfg.GetAPIKey,
		ToolExecution:        p.ToolExecution,
		MaxTurns:             p.MaxTurns,
		MaxToolCalls:         p.MaxToolCalls,
		MaxRepeatedToolCalls: p.MaxRepeatedToolCalls,
		ToolTimeout:          p.ToolTimeout,
		Host:                 r.cfg.Host,
	}
	for _, override := range overrides {
		if override != nil {
			override(&opts)
		}
	}
	if ph, ok := opts.Approver.(*promptHandlerOverride); ok {
		if p.Approval == nil {
			opts.Approver = nil
		} else {
			resolvedApprover, buildErr := p.Approval.buildApprover(ph.handler)
			if buildErr != nil {
				return nil, buildErr
			}
			opts.Approver = resolvedApprover
		}
	}
	opts.SystemPromptBuilder = resolveSystemPromptBuilder(opts.SystemPromptBuilder, skillIndex)
	if r.cfg.OffloadStore != nil {
		if opts.Context == nil {
			opts.Context = &session.ContextPolicy{OffloadStore: r.cfg.OffloadStore}
		} else if opts.Context.OffloadStore == nil {
			cp := *opts.Context
			cp.OffloadStore = r.cfg.OffloadStore
			opts.Context = &cp
		}
	}
	if err := validateNoReservedTools(opts.Tools, baseLoadSkill); err != nil {
		return nil, err
	}
	var activeOffload session.OffloadStore
	if opts.Context != nil && opts.Context.OffloadStore != nil {
		activeOffload = opts.Context.OffloadStore
		opts.Tools = append(opts.Tools, offloadTools(activeOffload)...)
	}
	if p.Sandbox {
		if err := validateNoSandboxToolConflict(opts.Tools); err != nil {
			return nil, err
		}
		openReq := WorkspaceOpenRequest{
			AppID:     r.cfg.AppID,
			UserID:    workspaceUserFromContext(ctx),
			SessionID: header.ID,
			Profile:   requested,
			Mounts:    slices.Clone(r.cfg.WorkspaceMounts),
		}
		var ws Workspace
		if r.cfg.LazyWorkspace {
			ws = NewLazyWorkspace(r.cfg.WorkspaceProvider, openReq)
		} else {
			var openErr error
			ws, openErr = r.cfg.WorkspaceProvider.Open(ctx, openReq)
			if openErr != nil {
				return nil, openErr
			}
		}
		sessionWS = ws
		opts.Tools = append(opts.Tools, workspaceTools(ws, activeOffload)...)
	}

	extraTools := diffExtraTools(baseTools, opts.Tools)
	sess, err := session.Open(ctx, opts)
	if err != nil {
		if sessionWS != nil {
			_ = sessionWS.Close()
		}
		return nil, err
	}
	if r.tools.hasDynamicSource() {
		r.mu.Lock()
		if !r.closed {
			r.sessions[sessID] = &trackedSession{
				id:          sessID,
				sess:        sess,
				profileName: requested,
				extraTools:  extraTools,
			}
		}
		r.mu.Unlock()
	}
	return sess, nil
}

func appendSkillIndex(prompt, skillIndex string) string {
	if skillIndex == "" {
		return prompt
	}
	return strings.TrimSpace(prompt + "\n\n" + skillIndex)
}

func resolveSystemPromptBuilder(b session.SystemPromptBuilder, skillIndex string) session.SystemPromptBuilder {
	switch v := b.(type) {
	case *basePromptOverride:
		return session.StaticSystemPrompt(appendSkillIndex(v.prompt, skillIndex))
	case *extraPromptBuilder:
		return &extraPromptBuilder{
			base:  resolveSystemPromptBuilder(v.base, skillIndex),
			extra: v.extra,
		}
	default:
		return b
	}
}

func cloneRawMap(in map[string]json.RawMessage) map[string]json.RawMessage {
	if in == nil {
		return nil
	}
	out := make(map[string]json.RawMessage, len(in))
	for k, raw := range in {
		out[k] = bytes.Clone(raw)
	}
	return out
}

// cloneProfile 深拷贝 AgentProfile 的引用与指针字段，防止外部修改污染 Runtime 内部配置。
func cloneProfile(p *AgentProfile) *AgentProfile {
	if p == nil {
		return nil
	}
	cp := *p
	if p.Temperature != nil {
		v := *p.Temperature
		cp.Temperature = &v
	}
	cp.SamplingParams = cloneRawMap(p.SamplingParams)
	cp.Tools = slices.Clone(p.Tools)
	cp.Skills = slices.Clone(p.Skills)
	if p.Approval != nil {
		ap := *p.Approval
		ap.Rules = maps.Clone(p.Approval.Rules)
		cp.Approval = &ap
	}
	if p.Compaction != nil {
		comp := *p.Compaction
		cp.Compaction = &comp
	}
	if p.Retry != nil {
		ret := *p.Retry
		if p.Retry.MaxTransportRetries != nil {
			v := *p.Retry.MaxTransportRetries
			ret.MaxTransportRetries = &v
		}
		if p.Retry.MaxRunRetries != nil {
			v := *p.Retry.MaxRunRetries
			ret.MaxRunRetries = &v
		}
		cp.Retry = &ret
	}
	return &cp
}

// Profile 按名称查找已加载的 AgentProfile。
func (r *Runtime) Profile(name string) (*AgentProfile, bool) {
	p, ok := r.profiles[name]
	if !ok {
		return nil, false
	}
	return cloneProfile(p), true
}

// Profiles 返回全部已加载的 AgentProfile。
func (r *Runtime) Profiles() []*AgentProfile {
	out := make([]*AgentProfile, 0, len(r.order))
	for _, name := range r.order {
		if p, ok := r.profiles[name]; ok {
			out = append(out, cloneProfile(p))
		}
	}
	return out
}

// Skill 按名称按需加载完整技能定义。
func (r *Runtime) Skill(ctx context.Context, name string) (Skill, error) {
	if r.skills == nil {
		return Skill{}, fmt.Errorf("%w: %s", ErrUnknownSkill, name)
	}
	return r.skills.Get(ctx, name)
}

// Tool 按名称查找已注册的工具（含本地与动态 MCP 工具）。
func (r *Runtime) Tool(name string) (agent.Tool, bool) {
	return r.tools.Get(name)
}

// ProfileSkills 返回指定 Profile 已装配的技能元数据列表副本。
func (r *Runtime) ProfileSkills(name string) ([]SkillMeta, bool) {
	r.mu.RLock()
	cp, ok := r.compiled[name]
	r.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return slices.Clone(cp.skillMetas), true
}

// ProfileTools 返回指定 Profile 已装配的工具列表副本（包含通配展开、MCP 工具、自动注入的 load_skill、offload 工具与沙箱标准工具）。
func (r *Runtime) ProfileTools(name string) ([]agent.Tool, bool) {
	r.mu.RLock()
	cp, ok := r.compiled[name]
	if !ok {
		r.mu.RUnlock()
		return nil, false
	}
	out := slices.Clone(cp.tools)
	sandbox := cp.profile != nil && cp.profile.Sandbox
	offload := r.cfg.OffloadStore
	r.mu.RUnlock()
	if offload != nil {
		out = append(out, offloadTools(offload)...)
	}
	if sandbox {
		out = append(out, workspaceTools(nil, offload)...)
	}
	return out, true
}

// ToolScope 描述工具所属的作用域分类。
type ToolScope string

const (
	ToolScopeGlobal  ToolScope = "global"
	ToolScopeSandbox ToolScope = "sandbox"
	ToolScopeMCP     ToolScope = "mcp"
)

// ToolSource 描述工具的来源分类。
type ToolSource string

const (
	ToolSourceBuiltin ToolSource = "builtin"
	ToolSourceLocal   ToolSource = "local"
)

// ToolInfo 描述已装配工具的只读自省元信息，包含作用域与来源标签。
type ToolInfo struct {
	Declaration ai.Tool
	Scope       ToolScope
	Source      string // ToolSourceBuiltin / ToolSourceLocal / "<mcp_server>"
}

// MCPServerStatus 描述单台 MCP 服务器的连通、就绪与熔断健康状态。
type MCPServerStatus struct {
	Name                string
	Ready               bool
	ToolCount           int
	CircuitState        string
	ConsecutiveFailures int
}

// RuntimeStatus 描述 Runtime 当前的只读运行状态快照。
type RuntimeStatus struct {
	Closed     bool
	MCPServers []MCPServerStatus
}

// ProbeMCPServer 对指定 MCP 服务器执行显式连通性探针（供激活预检或后台探活调用）。
func (r *Runtime) ProbeMCPServer(ctx context.Context, serverName string) error {
	dyn := r.tools.dynamicSource()
	if dyn == nil {
		return fmt.Errorf("%w: no mcp servers configured", ErrInvalidConfig)
	}
	return dyn.Probe(ctx, serverName)
}

// ProbeMCPServers 并行探测全部已配置 MCP 服务器的连通性，返回各服务器名对应的探测错误。
func (r *Runtime) ProbeMCPServers(ctx context.Context) map[string]error {
	dyn := r.tools.dynamicSource()
	if dyn == nil {
		return nil
	}
	return dyn.ProbeAll(ctx)
}

// Skills 返回当前 Runtime 已注册的全部可用技能元数据列表副本。
func (r *Runtime) Skills(ctx context.Context) []SkillMeta {
	if r.cfg.Skills == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	metas, err := r.cfg.Skills.List(ctx)
	if err != nil {
		return nil
	}
	return slices.Clone(metas)
}

// ToolInfos 返回指定 Profile（或 profileName 为空时返回全局已注册工具）的只读自省信息列表。
func (r *Runtime) ToolInfos(profileName string) ([]ToolInfo, bool) {
	if profileName == "" {
		r.mu.RLock()
		offload := r.cfg.OffloadStore
		var anySkills, anySandbox bool
		for _, cp := range r.compiled {
			if cp.loadSkill != nil {
				anySkills = true
			}
			if cp.profile != nil && cp.profile.Sandbox {
				anySandbox = true
			}
		}
		r.mu.RUnlock()

		var infos []ToolInfo
		for _, t := range r.tools.localTools() {
			infos = append(infos, ToolInfo{Declaration: t.Declaration(), Scope: ToolScopeGlobal, Source: string(ToolSourceLocal)})
		}
		r.forEachMCPServer(func(srv string, _ bool, srvTools []agent.Tool) {
			for _, t := range srvTools {
				infos = append(infos, ToolInfo{Declaration: t.Declaration(), Scope: ToolScopeMCP, Source: srv})
			}
		})
		if anySkills {
			infos = append(infos, ToolInfo{Declaration: tools.NewLoadSkillTool(nil).Declaration(), Scope: ToolScopeGlobal, Source: string(ToolSourceBuiltin)})
		}
		if offload != nil {
			for _, t := range offloadTools(offload) {
				infos = append(infos, ToolInfo{Declaration: t.Declaration(), Scope: ToolScopeGlobal, Source: string(ToolSourceBuiltin)})
			}
		}
		if anySandbox {
			for _, t := range workspaceTools(nil, offload) {
				infos = append(infos, ToolInfo{Declaration: t.Declaration(), Scope: ToolScopeSandbox, Source: string(ToolSourceBuiltin)})
			}
		}
		return infos, true
	}

	r.mu.RLock()
	cp, ok := r.compiled[profileName]
	sandbox := ok && cp.profile != nil && cp.profile.Sandbox
	r.mu.RUnlock()
	if !ok {
		return nil, false
	}

	ptools, ok := r.ProfileTools(profileName)
	if !ok {
		return nil, false
	}

	mcpSource := make(map[string]string)
	r.forEachMCPServer(func(srv string, _ bool, srvTools []agent.Tool) {
		for _, t := range srvTools {
			mcpSource[t.Declaration().Name] = srv
		}
	})

	infos := make([]ToolInfo, 0, len(ptools))
	for _, t := range ptools {
		decl := t.Declaration()
		switch {
		case sandbox && tools.IsSandboxToolName(decl.Name):
			infos = append(infos, ToolInfo{Declaration: decl, Scope: ToolScopeSandbox, Source: string(ToolSourceBuiltin)})
		case tools.IsReservedName(decl.Name):
			infos = append(infos, ToolInfo{Declaration: decl, Scope: ToolScopeGlobal, Source: string(ToolSourceBuiltin)})
		case mcpSource[decl.Name] != "":
			infos = append(infos, ToolInfo{Declaration: decl, Scope: ToolScopeMCP, Source: mcpSource[decl.Name]})
		default:
			infos = append(infos, ToolInfo{Declaration: decl, Scope: ToolScopeGlobal, Source: string(ToolSourceLocal)})
		}
	}
	return infos, true
}

type healthReportingToolSource interface {
	ServerHealth(server string) mcp.ServerHealth
}

// Status 返回当前 Runtime 的关闭状态与各 MCP 服务器连通与熔断状态快照。
func (r *Runtime) Status() RuntimeStatus {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()

	status := RuntimeStatus{Closed: closed}
	dyn := r.tools.dynamicSource()
	healthReporter, _ := dyn.(healthReportingToolSource)
	r.forEachMCPServer(func(name string, ready bool, srvTools []agent.Tool) {
		entry := MCPServerStatus{
			Name:         name,
			Ready:        ready,
			ToolCount:    len(srvTools),
			CircuitState: string(mcp.CircuitClosed),
		}
		if healthReporter != nil {
			h := healthReporter.ServerHealth(name)
			entry.Ready = h.Ready
			if h.CircuitState != "" {
				entry.CircuitState = string(h.CircuitState)
			}
			entry.ConsecutiveFailures = h.ConsecutiveFailures
		}
		status.MCPServers = append(status.MCPServers, entry)
	})
	return status
}

func (r *Runtime) forEachMCPServer(fn func(name string, ready bool, tools []agent.Tool)) {
	dyn := r.tools.dynamicSource()
	if dyn == nil {
		return
	}
	for _, name := range dyn.ServerNames() {
		srvTools, _ := dyn.ServerTools(name)
		fn(name, dyn.ServerReady(name), srvTools)
	}
}

func offloadTools(store session.OffloadStore) []agent.Tool {
	if store == nil {
		return nil
	}
	out := []agent.Tool{tools.NewReadOffloadTool(store)}
	if searcher, ok := store.(tools.OffloadSearcher); ok {
		out = append(out, tools.NewGrepOffloadTool(searcher))
	}
	return out
}

const stageOffloadChunkBytes = 1 << 20 // 1 MiB 单片写入上限

func workspaceTools(ws Workspace, offload session.OffloadStore) []agent.Tool {
	if ws == nil {
		out := []agent.Tool{
			tools.NewBashTool(nil),
			tools.NewReadFileTool(nil),
			tools.NewWriteFileTool(nil),
		}
		if offload != nil {
			out = append(out, tools.NewStageOffloadTool(nil))
		}
		return out
	}
	out := []agent.Tool{
		tools.NewBashTool(func(ctx context.Context, command string, timeout time.Duration) (string, string, int, error) {
			res, err := ws.Exec(ctx, ExecRequest{Command: command, Timeout: timeout})
			return res.Stdout, res.Stderr, res.ExitCode, err
		}),
		tools.NewReadFileTool(ws.ReadFile),
		tools.NewWriteFileTool(ws.WriteFile),
	}
	if offload != nil {
		stager := func(ctx context.Context, ref, destPath string) (string, error) {
			rawReader, ok := offload.(session.OffloadRawReader)
			if !ok {
				return "", fmt.Errorf("offload store does not support raw reading")
			}
			data, err := rawReader.ReadRaw(ctx, ref)
			if err != nil {
				return "", err
			}
			if err := writeWorkspaceChunked(ctx, ws, destPath, data); err != nil {
				return "", err
			}
			return fmt.Sprintf("staged %d bytes from %q to %q", len(data), ref, destPath), nil
		}
		out = append(out, tools.NewStageOffloadTool(stager))
	}
	return out
}

func writeWorkspaceChunked(ctx context.Context, ws Workspace, destPath string, data []byte) error {
	if len(data) <= stageOffloadChunkBytes {
		return ws.WriteFile(ctx, destPath, data)
	}
	var partPaths []string
	cleanup := func() {
		if len(partPaths) == 0 {
			return
		}
		var quoted []string
		for _, p := range partPaths {
			quoted = append(quoted, shellQuote(p))
		}
		_, _ = ws.Exec(context.WithoutCancel(ctx), ExecRequest{
			Command: "rm -f " + strings.Join(quoted, " "),
			Timeout: 10 * time.Second,
		})
	}

	for offset := 0; offset < len(data); offset += stageOffloadChunkBytes {
		end := min(offset+stageOffloadChunkBytes, len(data))
		partPath := fmt.Sprintf("%s.part.%d", destPath, len(partPaths))
		partPaths = append(partPaths, partPath)
		if err := ws.WriteFile(ctx, partPath, data[offset:end]); err != nil {
			cleanup()
			return err
		}
	}

	var quotedParts []string
	for _, p := range partPaths {
		quotedParts = append(quotedParts, shellQuote(p))
	}
	cmd := fmt.Sprintf("cat %s > %s && rm -f %s",
		strings.Join(quotedParts, " "),
		shellQuote(destPath),
		strings.Join(quotedParts, " "),
	)
	res, err := ws.Exec(ctx, ExecRequest{Command: cmd, Timeout: 30 * time.Second})
	if err != nil {
		cleanup()
		return err
	}
	if res.ExitCode != 0 {
		cleanup()
		return fmt.Errorf("merge staged chunks failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

// Close 关闭内部动态工具连接并清理活跃会话跟踪表，幂等安全。
func (r *Runtime) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.closed = true
	clear(r.sessions)
	r.mu.Unlock()
	return r.tools.Close(ctx)
}

func (r *Runtime) unregisterSession(id uint64) {
	r.mu.Lock()
	delete(r.sessions, id)
	r.mu.Unlock()
}

func (r *Runtime) onMCPToolsChanged(serverName string) {
	type pendingUpdate struct {
		id    uint64
		sess  *session.Session
		tools []agent.Tool
	}
	var updates []pendingUpdate

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	for name, cp := range r.compiled {
		if !r.tools.usesDynamicServer(cp.profile.Tools, serverName) {
			continue
		}
		resolved, err := r.resolveProfileTools(cp.profile.Tools, cp.loadSkill)
		if err != nil {
			slog.Warn("runtime: failed to refresh profile tools after mcp change",
				"profile", name, "server", serverName, "error", err)
			continue
		}
		if cp.profile != nil && cp.profile.Sandbox {
			if err := validateNoSandboxToolConflict(resolved); err != nil {
				slog.Warn("runtime: mcp tool conflicts with sandbox built-in tools",
					"profile", name, "server", serverName, "error", err)
				continue
			}
		}
		cp.tools = resolved
	}
	for _, ts := range r.sessions {
		cp, ok := r.compiled[ts.profileName]
		if !ok || !r.tools.usesDynamicServer(cp.profile.Tools, serverName) {
			continue
		}
		merged := mergeToolLists(cp.tools, ts.extraTools)
		updates = append(updates, pendingUpdate{
			id:    ts.id,
			sess:  ts.sess,
			tools: merged,
		})
	}
	r.mu.Unlock()

	for _, u := range updates {
		if err := u.sess.ScheduleTools(context.Background(), u.tools); errors.Is(err, session.ErrClosed) {
			r.unregisterSession(u.id)
		}
	}
}

func (r *Runtime) resolveProfileTools(names []string, loadSkill agent.Tool) ([]agent.Tool, error) {
	selected, err := r.tools.Select(names)
	if err != nil {
		return nil, err
	}
	if loadSkill == nil {
		return selected, nil
	}
	skillToolName := loadSkill.Declaration().Name
	for _, t := range selected {
		if t != nil && t.Declaration().Name == skillToolName {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateTool, skillToolName)
		}
	}
	return append(selected, loadSkill), nil
}

func validateNoSandboxToolConflict(list []agent.Tool) error {
	for _, t := range list {
		if t != nil && tools.IsSandboxToolName(t.Declaration().Name) {
			return fmt.Errorf("%w: %s is reserved when sandbox is enabled", ErrDuplicateTool, t.Declaration().Name)
		}
	}
	return nil
}

func validateNoReservedTools(list []agent.Tool, allowedLoadSkill agent.Tool) error {
	for _, t := range list {
		if t == nil {
			continue
		}
		name := t.Declaration().Name
		if !tools.IsReservedName(name) {
			continue
		}
		if name == tools.LoadSkillToolName && allowedLoadSkill != nil && t == allowedLoadSkill {
			continue
		}
		return fmt.Errorf("%w: %s is reserved for built-in runtime tool", ErrDuplicateTool, name)
	}
	return nil
}

func diffExtraTools(base, final []agent.Tool) []agent.Tool {
	baseNames := make(map[string]struct{}, len(base))
	for _, t := range base {
		if t != nil {
			baseNames[t.Declaration().Name] = struct{}{}
		}
	}
	var extra []agent.Tool
	for _, t := range final {
		if t == nil {
			continue
		}
		if _, ok := baseNames[t.Declaration().Name]; !ok {
			extra = append(extra, t)
		}
	}
	return extra
}

func mergeToolLists(lists ...[]agent.Tool) []agent.Tool {
	out := make([]agent.Tool, 0)
	seen := make(map[string]struct{})
	for _, list := range lists {
		for _, t := range list {
			if t == nil {
				continue
			}
			n := t.Declaration().Name
			if _, dup := seen[n]; dup {
				continue
			}
			seen[n] = struct{}{}
			out = append(out, t)
		}
	}
	return out
}
