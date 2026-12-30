package mcp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/muxi-Infra/MAgent/pkg/agent"
)

// ManagerOptions 配置 MCP Manager 的变更通知与日志输出。
type ManagerOptions struct {
	// OnToolsChanged 在任一服务器工具集发生变更或重连上线时触发。
	OnToolsChanged func(serverName string)
	// Logger 可选日志器，为空时使用 slog.Default()。
	Logger *slog.Logger

	transportFactory transportFactory
	nowFn            func() time.Time
}

// Manager 统一管理一组命名 MCP 客户端连接、工具快照、断线重连、多端点调度与熔断状态。
type Manager struct {
	opts    ManagerOptions
	logger  *slog.Logger
	factory transportFactory
	nowFn   func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	order   []string
	servers map[string]*managedServer
	byAlias map[string]*managedServer

	closeOnce sync.Once
}

// NewManager 校验并启动所有配置的 MCP 服务器。
// 非 Optional 服务器在启动握手或首次拉取工具失败时会立即返回错误并清理已建连接；
// Optional 服务器启动失败时记录告警并转入后台重连。
func NewManager(ctx context.Context, servers map[string]ServerConfig, opts ManagerOptions) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(servers))
	sanitizedServers := make(map[string]string, len(servers))
	for name, cfg := range servers {
		if err := cfg.Validate(name); err != nil {
			return nil, err
		}
		sanitized, err := sanitizeServerName(name)
		if err != nil {
			return nil, err
		}
		if prev, dup := sanitizedServers[sanitized]; dup {
			return nil, fmt.Errorf("%w: server %q collides with %q after sanitization (%q)", ErrDuplicateName, name, prev, sanitized)
		}
		sanitizedServers[sanitized] = name
		names = append(names, name)
	}
	slices.Sort(names)

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	factory := opts.transportFactory
	if factory == nil {
		factory = defaultTransportFactory
	}
	nowFn := opts.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	mgrCtx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		opts:    opts,
		logger:  logger,
		factory: factory,
		nowFn:   nowFn,
		ctx:     mgrCtx,
		cancel:  cancel,
		order:   names,
		servers: make(map[string]*managedServer, len(names)),
		byAlias: make(map[string]*managedServer, len(names)*2),
	}

	for _, name := range names {
		cfg := servers[name].withDefaults()
		srv := newManagedServer(m, name, cfg)
		m.servers[name] = srv
		m.byAlias[name] = srv
		if sanitized, err := sanitizeServerName(name); err == nil {
			m.byAlias[sanitized] = srv
		}
	}

	var (
		startWG  sync.WaitGroup
		errOnce  sync.Once
		startErr error
	)
	for _, name := range names {
		srv := m.servers[name]
		startWG.Add(1)
		go func(s *managedServer) {
			defer startWG.Done()
			if err := s.start(ctx); err != nil {
				errOnce.Do(func() {
					startErr = err
				})
			}
		}(srv)
	}
	startWG.Wait()
	if startErr != nil {
		_ = m.Close(context.Background())
		return nil, startErr
	}
	return m, nil
}

// ServerNames 返回按字典序排列的已配置服务器名称列表。
func (m *Manager) ServerNames() []string {
	if m == nil {
		return nil
	}
	return slices.Clone(m.order)
}

// ServerTools 返回指定服务器（支持原始名称或清洗后名称）当前已缓存的可用工具列表副本。
func (m *Manager) ServerTools(serverName string) ([]agent.Tool, bool) {
	if m == nil {
		return nil, false
	}
	srv, ok := m.byAlias[serverName]
	if !ok {
		return nil, false
	}
	return srv.toolsSnapshot(), true
}

// ServerReady 报告指定服务器（支持原始名称或清洗后名称）当前是否处于连接就绪状态。
func (m *Manager) ServerReady(serverName string) bool {
	if m == nil {
		return false
	}
	srv, ok := m.byAlias[serverName]
	if !ok {
		return false
	}
	return srv.isReady()
}

// ServerHealth 返回指定服务器的聚合就绪状态、熔断状态与最大连续失败次数。
func (m *Manager) ServerHealth(serverName string) ServerHealth {
	if m == nil {
		return ServerHealth{CircuitState: CircuitClosed}
	}
	srv, ok := m.byAlias[serverName]
	if !ok {
		return ServerHealth{CircuitState: CircuitClosed}
	}
	return srv.health()
}

// ServerPrefixes 返回指定服务器名及其清洗后别名对应的工具匹配前缀（如 "<name>__"）。
func (m *Manager) ServerPrefixes(serverName string) []string {
	prefixes := []string{serverName + "__"}
	if sanitized, err := SanitizeIdentifier(serverName); err == nil && sanitized != serverName {
		prefixes = append(prefixes, sanitized+"__")
	}
	return prefixes
}

// Probe 对指定服务器执行显式连通性探针（已连接则优先发送 Ping 并在协议不支持时回退 ListTools，未连接则尝试握手建连）。
func (m *Manager) Probe(ctx context.Context, serverName string) error {
	if m == nil {
		return fmt.Errorf("%w: manager is nil", ErrServerConnect)
	}
	srv, ok := m.byAlias[serverName]
	if !ok {
		return fmt.Errorf("%w: unknown server %q", ErrInvalidConfig, serverName)
	}
	return srv.probe(ctx)
}

// ProbeAll 并行探测所有已配置服务器的连通性，返回各服务器名对应的探测错误（nil 表示连通正常）。
func (m *Manager) ProbeAll(ctx context.Context) map[string]error {
	if m == nil || len(m.order) == 0 {
		return nil
	}
	results := make(map[string]error, len(m.order))
	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for _, name := range m.order {
		srv := m.servers[name]
		wg.Add(1)
		go func(name string, s *managedServer) {
			defer wg.Done()
			err := s.probe(ctx)
			mu.Lock()
			results[name] = err
			mu.Unlock()
		}(name, srv)
	}
	wg.Wait()
	return results
}

// Close 停止所有后台重连协程并关闭全部 MCP 会话连接。
func (m *Manager) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	var firstErr error
	m.closeOnce.Do(func() {
		m.cancel()
		for _, name := range m.order {
			if err := m.servers[name].closeAllSessions(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		done := make(chan struct{})
		go func() {
			m.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			if firstErr == nil {
				firstErr = ctx.Err()
			}
		}
	})
	return firstErr
}

type managedServer struct {
	mgr       *Manager
	name      string
	cfg       ServerConfig
	client    *sdkmcp.Client
	endpoints []*endpointState
	rrCursor  atomic.Uint64

	loopsOnce sync.Once

	mu    sync.RWMutex
	tools []agent.Tool

	// refreshCh 合并高频 list_changed 通知，避免并发拉取乱序覆盖快照。
	refreshCh chan struct{}
}

func newManagedServer(mgr *Manager, name string, cfg ServerConfig) *managedServer {
	epURLs := cfg.resolvedEndpoints()
	if len(epURLs) == 0 {
		// stdio 等无 URL 传输保持单端点槽位。
		epURLs = []string{cfg.URL}
	}
	endpoints := make([]*endpointState, 0, len(epURLs))
	for _, u := range epURLs {
		endpoints = append(endpoints, newEndpointState(u))
	}

	s := &managedServer{
		mgr:       mgr,
		name:      name,
		cfg:       cfg,
		endpoints: endpoints,
		refreshCh: make(chan struct{}, 1),
	}
	s.client = sdkmcp.NewClient(&sdkmcp.Implementation{
		Name:    "magent-runtime",
		Version: "v1",
	}, &sdkmcp.ClientOptions{
		Logger: mgr.logger,
		ToolListChangedHandler: func(_ context.Context, _ *sdkmcp.ToolListChangedRequest) {
			s.triggerRefresh()
		},
	})
	return s
}

func (s *managedServer) start(ctx context.Context) error {
	if len(s.cfg.StaticTools) > 0 {
		tools, err := s.compileStaticTools()
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.tools = tools
		s.mu.Unlock()
		return nil
	}
	if err := s.connectAnyAndLoad(ctx); err != nil {
		if !s.cfg.Optional {
			return err
		}
		s.mgr.logger.Warn("optional mcp server failed on startup, scheduling background reconnect",
			"server", s.name, "error", err)
		s.startLoops(false)
		return nil
	}
	s.startLoops(true)
	return nil
}

func (s *managedServer) startLoops(connected bool) {
	s.loopsOnce.Do(func() {
		s.mgr.wg.Add(1)
		go s.refreshLoop()

		s.mgr.wg.Add(1)
		go s.watchLoop(connected)
	})
}

func (s *managedServer) hasStaticTools() bool {
	return len(s.cfg.StaticTools) > 0
}

func (s *managedServer) compileStaticTools() ([]agent.Tool, error) {
	list := make([]agent.Tool, 0, len(s.cfg.StaticTools))
	seen := make(map[string]string, len(s.cfg.StaticTools))
	for _, st := range s.cfg.StaticTools {
		exposedName, err := FormatToolName(s.name, st.Name)
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[exposedName]; dup {
			return nil, fmt.Errorf("%w: server %q static tools %q and %q collide as %q",
				ErrDuplicateName, s.name, prev, st.Name, exposedName)
		}
		seen[exposedName] = st.Name
		remote := &sdkmcp.Tool{
			Name:        st.Name,
			Description: st.Description,
		}
		if len(st.InputSchema) > 0 {
			remote.InputSchema = st.InputSchema
		}
		adapted, err := newMCPTool(s.name, exposedName, remote, s.cfg.ToolTimeout, s)
		if err != nil {
			return nil, err
		}
		list = append(list, adapted)
	}
	return list, nil
}

// callTool 按轮询与节点级熔断选择后端实例执行 tools/call。
// 仅在建连阶段自动故障转移到下一个健康节点；请求已发出后的超时/断流不跨节点重试，防止非幂等工具重复执行。
func (s *managedServer) callTool(ctx context.Context, params *sdkmcp.CallToolParams, timeout time.Duration) (*sdkmcp.CallToolResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	total := len(s.endpoints)
	if total == 0 {
		return nil, fmt.Errorf("%w: server %q has no endpoints", ErrServerConnect, s.name)
	}

	start := int((s.rrCursor.Add(1) - 1) % uint64(total))
	now := s.mgr.nowFn()

	var (
		acquired   bool
		lastErr    error
		triedCount int
	)

	for offset := 0; offset < total; offset++ {
		ep := s.endpoints[(start+offset)%total]
		ok, isHalfOpen := ep.tryAcquire(now, s.cfg.CircuitBreaker)
		if !ok {
			continue
		}
		acquired = true
		triedCount++

		sess := ep.activeSession()
		if sess == nil && (s.hasStaticTools() || isHalfOpen) {
			if err := s.connectEndpointExclusive(ctx, ep, false); err != nil {
				if errors.Is(ctx.Err(), context.Canceled) {
					if isHalfOpen {
						ep.releaseHalfOpen()
					}
					return nil, ctx.Err()
				}
				ep.recordFailure(s.mgr.nowFn(), s.cfg.CircuitBreaker)
				lastErr = err
				// 建连阶段失败可继续故障转移到下一个健康实例。
				continue
			}
			sess = ep.activeSession()
		}
		if sess == nil {
			if isHalfOpen {
				ep.releaseHalfOpen()
			}
			lastErr = fmt.Errorf("mcp server %q is disconnected", s.name)
			continue
		}

		callCtx := withToolCallScope(ctx)
		var cancel context.CancelFunc
		if timeout > 0 {
			callCtx, cancel = context.WithTimeout(callCtx, timeout)
		}
		res, err := sess.CallTool(callCtx, params)
		if cancel != nil {
			cancel()
		}

		if err == nil {
			ep.recordSuccess()
			return res, nil
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			if isHalfOpen {
				ep.releaseHalfOpen()
			}
			return nil, ctx.Err()
		}
		if !isInfraFailure(ctx, err) {
			// 业务/协议级 JSON-RPC Error（含经 wrapBusinessErrorResponse 包装的 4xx）证明节点存活。
			ep.recordSuccess()
			return nil, err
		}

		_ = ep.closeIfSame(sess)
		ep.recordFailure(s.mgr.nowFn(), s.cfg.CircuitBreaker)
		return nil, err
	}

	if !acquired || triedCount == 0 {
		return nil, fmt.Errorf("%w: server %q all endpoints are open", ErrCircuitOpen, s.name)
	}
	return nil, lastErr
}

func (s *managedServer) connectEndpointExclusive(ctx context.Context, ep *endpointState, startReconnectOnFail bool) error {
	if ep.activeSession() != nil {
		return nil
	}
	ep.connMu.Lock()
	defer ep.connMu.Unlock()
	if ep.activeSession() != nil {
		return nil
	}
	if err := s.connectEndpoint(ctx, ep); err != nil {
		if startReconnectOnFail && !s.cfg.Reconnect.Disabled {
			s.startLoops(false)
		}
		return err
	}
	s.startLoops(true)
	return nil
}

func (s *managedServer) connectAnyAndLoad(ctx context.Context) error {
	var lastErr error
	for _, ep := range s.endpoints {
		ep.connMu.Lock()
		err := s.connectEndpoint(ctx, ep)
		ep.connMu.Unlock()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	return lastErr
}

func (s *managedServer) connectEndpoint(ctx context.Context, ep *endpointState) error {
	connCtx, cancel := context.WithTimeout(ctx, s.cfg.ConnectTimeout)
	defer cancel()

	epCfg := s.cfg
	if ep.url != "" {
		epCfg.URL = ep.url
	}
	tr, err := s.mgr.factory(s.name, epCfg)
	if err != nil {
		return err
	}
	sess, err := s.client.Connect(connCtx, tr, nil)
	if err != nil {
		return fmt.Errorf("%w: server %q: %v", ErrServerConnect, s.name, err)
	}

	if !s.hasStaticTools() {
		tools, err := s.fetchTools(connCtx, sess)
		if err != nil {
			_ = sess.Close()
			return err
		}
		s.mu.Lock()
		s.tools = tools
		s.mu.Unlock()
	}

	ep.setSession(sess)
	return nil
}

func (s *managedServer) probe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var lastErr error
	for _, ep := range s.endpoints {
		if err := s.probeEndpoint(ctx, ep); err == nil {
			return nil
		} else {
			lastErr = err
		}
	}
	return lastErr
}

func (s *managedServer) probeEndpoint(ctx context.Context, ep *endpointState) error {
	sess := ep.activeSession()
	if sess == nil {
		err := s.connectEndpointExclusive(ctx, ep, true)
		if err != nil && isInfraFailure(ctx, err) {
			ep.recordFailure(s.mgr.nowFn(), s.cfg.CircuitBreaker)
		}
		return err
	}
	probeCtx, cancel := context.WithTimeout(ctx, s.cfg.ConnectTimeout)
	defer cancel()
	if err := sess.Ping(probeCtx, nil); err != nil {
		// 部分新版服务端或简化实现未注册 ping handler，仅对明确不支持的方法回退 ListTools 探活。
		if strings.Contains(strings.ToLower(err.Error()), "not supported") || strings.Contains(err.Error(), "-32601") {
			if _, listErr := sess.ListTools(probeCtx, nil); listErr == nil {
				ep.recordSuccess()
				return nil
			} else {
				err = listErr
			}
		}
		_ = ep.closeIfSame(sess)
		if isInfraFailure(ctx, err) {
			ep.recordFailure(s.mgr.nowFn(), s.cfg.CircuitBreaker)
		}
		return fmt.Errorf("%w: server %q probe failed: %v", ErrServerConnect, s.name, err)
	}
	ep.recordSuccess()
	return nil
}

func (s *managedServer) fetchTools(ctx context.Context, sess *sdkmcp.ClientSession) ([]agent.Tool, error) {
	var list []agent.Tool
	seen := make(map[string]string)
	for remote, err := range sess.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("mcp: list tools for server %q: %w", s.name, err)
		}
		exposedName, err := FormatToolName(s.name, remote.Name)
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[exposedName]; dup {
			return nil, fmt.Errorf("%w: server %q tools %q and %q collide as %q",
				ErrDuplicateName, s.name, prev, remote.Name, exposedName)
		}
		seen[exposedName] = remote.Name

		adapted, err := newMCPTool(s.name, exposedName, remote, s.cfg.ToolTimeout, s)
		if err != nil {
			return nil, err
		}
		list = append(list, adapted)
	}
	return list, nil
}

func (s *managedServer) triggerRefresh() {
	select {
	case s.refreshCh <- struct{}{}:
	default:
	}
}

func (s *managedServer) refreshLoop() {
	defer s.mgr.wg.Done()
	for {
		select {
		case <-s.mgr.ctx.Done():
			return
		case <-s.refreshCh:
			if s.hasStaticTools() {
				continue
			}
			sess := s.firstActiveSession()
			if sess == nil {
				continue
			}
			reqCtx, cancel := context.WithTimeout(s.mgr.ctx, s.cfg.ConnectTimeout)
			tools, err := s.fetchTools(reqCtx, sess)
			cancel()
			if err != nil {
				s.mgr.logger.Warn("mcp tools refresh failed, keeping previous snapshot",
					"server", s.name, "error", err)
				continue
			}
			s.mu.Lock()
			s.tools = tools
			s.mu.Unlock()
			s.notifyChanged()
		}
	}
}

func (s *managedServer) watchLoop(connected bool) {
	defer s.mgr.wg.Done()
	for {
		if connected {
			ep, sess := s.firstActiveEndpointSession()
			if sess != nil {
				_ = sess.Wait()
			}
			if s.mgr.ctx.Err() != nil {
				return
			}
			if ep != nil && sess != nil {
				_ = ep.closeIfSame(sess)
			}
			s.mgr.logger.Warn("mcp server disconnected", "server", s.name)
		}

		if s.cfg.Reconnect.Disabled {
			return
		}
		if !s.reconnectWithBackoff() {
			return
		}
		connected = true
		s.notifyChanged()
	}
}

func (s *managedServer) reconnectWithBackoff() bool {
	delay := s.cfg.Reconnect.InitialDelay
	maxRetries := s.cfg.Reconnect.MaxRetries
	for attempt := 1; maxRetries == 0 || attempt <= maxRetries; attempt++ {
		jitter := time.Duration(float64(delay) * (0.8 + 0.4*rand.Float64()))
		timer := time.NewTimer(jitter)
		select {
		case <-s.mgr.ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}

		if s.firstActiveSession() != nil {
			return true
		}
		if err := s.connectAnyAndLoad(s.mgr.ctx); err == nil {
			s.mgr.logger.Info("mcp server reconnected", "server", s.name, "attempt", attempt)
			return true
		} else {
			s.mgr.logger.Warn("mcp server reconnect attempt failed",
				"server", s.name, "attempt", attempt, "error", err)
		}

		delay *= 2
		if delay > s.cfg.Reconnect.MaxDelay {
			delay = s.cfg.Reconnect.MaxDelay
		}
	}
	return false
}

func (s *managedServer) notifyChanged() {
	if s.mgr.opts.OnToolsChanged != nil && s.mgr.ctx.Err() == nil {
		s.mgr.opts.OnToolsChanged(s.name)
	}
}

func (s *managedServer) firstActiveSession() *sdkmcp.ClientSession {
	_, sess := s.firstActiveEndpointSession()
	return sess
}

func (s *managedServer) firstActiveEndpointSession() (*endpointState, *sdkmcp.ClientSession) {
	for _, ep := range s.endpoints {
		if sess := ep.activeSession(); sess != nil {
			return ep, sess
		}
	}
	return nil, nil
}

func (s *managedServer) toolsSnapshot() []agent.Tool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.tools)
}

func (s *managedServer) isReady() bool {
	return s.health().Ready
}

func (s *managedServer) health() ServerHealth {
	now := s.mgr.nowFn()
	var (
		anyReady    bool
		anyClosed   bool
		anyHalfOpen bool
		maxFailures int
	)
	for _, ep := range s.endpoints {
		ready, st, failures := ep.snapshot(now, s.cfg.CircuitBreaker)
		if ready {
			anyReady = true
		}
		if failures > maxFailures {
			maxFailures = failures
		}
		switch st {
		case CircuitClosed:
			anyClosed = true
		case CircuitHalfOpen:
			anyHalfOpen = true
		}
	}
	aggState := CircuitOpen
	switch {
	case anyClosed:
		aggState = CircuitClosed
	case anyHalfOpen:
		aggState = CircuitHalfOpen
	}
	if len(s.endpoints) == 0 {
		aggState = CircuitClosed
	}
	return ServerHealth{
		Ready:               anyReady,
		CircuitState:        aggState,
		ConsecutiveFailures: maxFailures,
	}
}

func (s *managedServer) closeAllSessions() error {
	var firstErr error
	for _, ep := range s.endpoints {
		if err := ep.closeSession(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
