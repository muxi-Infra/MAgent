// Package runtime 为可选组装层，负责 Profile 加载、工具与技能注册以及 session.Options 自动装配。
package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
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
	ErrNotImplemented       = errors.New("runtime: not implemented")
)

// OpenOption 允许在 OpenSession 时按需覆盖装配出的 session.Options。
type OpenOption func(*session.Options)

// Config 定义初始化 Runtime 所需的模型目录、工具池、Profile 与技能注册表。
type Config struct {
	Models        *ai.Models
	Tools         []agent.Tool
	ProfileDirs   []string
	Profiles      []AgentProfile
	Skills        SkillRegistry
	PromptHandler ApprovalPromptHandler
	GetAPIKey     func(ctx context.Context, provider ai.ProviderID) (string, error)
	Host          session.Host
	StoreFactory  store.Factory
}

type compiledProfile struct {
	profile      *AgentProfile
	model        *ai.Model
	tools        []agent.Tool
	skillIndex   string
	approver     session.Approver
	systemPrompt string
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
}

// New 构建 ToolRegistry、校验模型/工具/技能/审批交叉配置并编译所有 Profile。
func New(cfg Config) (*Runtime, error) {
	if cfg.Models == nil {
		return nil, fmt.Errorf("%w: Models is required", ErrInvalidConfig)
	}
	toolReg, err := NewToolRegistry(cfg.Tools...)
	if err != nil {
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

	r := &Runtime{
		models:   cfg.Models,
		tools:    toolReg,
		skills:   cfg.Skills,
		profiles: make(map[string]*AgentProfile, len(all)),
		compiled: make(map[string]*compiledProfile, len(all)),
		cfg:      cfg,
	}

	for i := range all {
		profile := cloneProfile(&all[i])
		if strings.TrimSpace(profile.Name) == "" {
			return nil, fmt.Errorf("%w: profile name is required", ErrInvalidConfig)
		}
		if _, exists := r.profiles[profile.Name]; exists {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateProfile, profile.Name)
		}
		cp, err := r.compileProfile(profile)
		if err != nil {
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
	model, ok := r.models.ChatModel(profile.Provider, profile.Model)
	if !ok || model == nil {
		return nil, fmt.Errorf("%w: %s/%s (register via built-in catalog or ai.Models.Register)", ErrUnknownModel, profile.Provider, profile.Model)
	}
	if !validThinkingLevel(profile.ThinkingLevel) {
		return nil, fmt.Errorf("%w: invalid thinking level %q", ErrInvalidConfig, profile.ThinkingLevel)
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
	tools, err := r.tools.Select(profile.Tools)
	if err != nil {
		return nil, err
	}
	tools = slices.Clone(tools)
	var skillIndex string
	if len(profile.Skills) > 0 {
		if r.skills == nil {
			return nil, fmt.Errorf("%w: profile %q requires skills but Skills registry is nil", ErrInvalidConfig, profile.Name)
		}
		index, _, loadTool, err := PrepareSkills(context.Background(), r.skills, profile.Skills)
		if err != nil {
			return nil, err
		}
		skillIndex = index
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
	prompt := profile.SystemPrompt
	if skillIndex != "" {
		prompt = strings.TrimSpace(prompt + "\n\n" + skillIndex)
	}
	return &compiledProfile{
		profile:      profile,
		model:        ai.CloneModel(model),
		tools:        tools,
		skillIndex:   skillIndex,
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
	cp, ok := r.compiled[requested]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrProfileNotFound, requested)
	}
	p := cp.profile
	streamDefaults := agent.StreamDefaults{
		MaxTokens:      p.MaxTokens,
		CacheRetention: p.CacheRetention,
		SamplingParams: cloneRawMap(p.SamplingParams),
	}
	if p.Temperature != nil {
		v := *p.Temperature
		streamDefaults.Temperature = &v
	}
	opts := session.Options{
		Models:               r.models,
		Model:                ai.CloneModel(cp.model),
		Store:                st,
		ThinkingLevel:        p.ThinkingLevel,
		Tools:                slices.Clone(cp.tools),
		SystemPromptBuilder:  session.StaticSystemPrompt(cp.systemPrompt),
		Compaction:           p.Compaction,
		Retry:                p.Retry,
		Approver:             cp.approver,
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
	if opts.Context != nil && opts.Context.OffloadStore != nil && !hasToolNamed(opts.Tools, "read_offload") {
		opts.Tools = append(opts.Tools, tools.NewReadOffloadTool(opts.Context.OffloadStore))
	}
	return session.Open(ctx, opts)
}

func hasToolNamed(list []agent.Tool, name string) bool {
	return slices.ContainsFunc(list, func(t agent.Tool) bool {
		return t != nil && t.Declaration().Name == name
	})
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

// Tool 按名称查找已注册的工具。
func (r *Runtime) Tool(name string) (agent.Tool, bool) {
	return r.tools.Get(name)
}
