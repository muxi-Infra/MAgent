package mcp

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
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
}

// Manager 统一管理一组命名 MCP 客户端连接、工具快照、断线重连与优雅关闭。
type Manager struct {
	opts    ManagerOptions
	logger  *slog.Logger
	factory transportFactory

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

	mgrCtx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		opts:    opts,
		logger:  logger,
		factory: factory,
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
			if err := m.servers[name].closeSession(); err != nil && firstErr == nil {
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
	mgr    *Manager
	name   string
	cfg    ServerConfig
	client *sdkmcp.Client

	connMu    sync.Mutex
	loopsOnce sync.Once

	mu      sync.RWMutex
	session *sdkmcp.ClientSession
	tools   []agent.Tool
	ready   bool

	// refreshCh 合并高频 list_changed 通知，避免并发拉取乱序覆盖快照。
	refreshCh chan struct{}
}

func newManagedServer(mgr *Manager, name string, cfg ServerConfig) *managedServer {
	s := &managedServer{
		mgr:       mgr,
		name:      name,
		cfg:       cfg,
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
		s.ready = false
		s.mu.Unlock()
		return nil
	}
	if err := s.connectAndLoad(ctx); err != nil {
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

func (s *managedServer) ensureConnected(ctx context.Context) error {
	return s.connectExclusive(ctx, false)
}

func (s *managedServer) connectExclusive(ctx context.Context, startReconnectOnFail bool) error {
	if s.activeSession() != nil {
		return nil
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.activeSession() != nil {
		return nil
	}
	if err := s.connectAndLoad(ctx); err != nil {
		if startReconnectOnFail && !s.cfg.Reconnect.Disabled {
			s.startLoops(false)
		}
		return err
	}
	s.startLoops(true)
	return nil
}

func (s *managedServer) probe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sess := s.activeSession()
	if sess == nil {
		return s.connectExclusive(ctx, true)
	}
	probeCtx, cancel := context.WithTimeout(ctx, s.cfg.ConnectTimeout)
	defer cancel()
	if err := sess.Ping(probeCtx, nil); err != nil {
		// 部分新版服务端或简化实现未注册 ping handler，仅对明确不支持的方法回退 ListTools 探活。
		if strings.Contains(strings.ToLower(err.Error()), "not supported") || strings.Contains(err.Error(), "-32601") {
			if _, listErr := sess.ListTools(probeCtx, nil); listErr == nil {
				return nil
			} else {
				err = listErr
			}
		}
		_ = s.closeIfSame(sess)
		return fmt.Errorf("%w: server %q probe failed: %v", ErrServerConnect, s.name, err)
	}
	return nil
}

func (s *managedServer) connectAndLoad(ctx context.Context) error {
	connCtx, cancel := context.WithTimeout(ctx, s.cfg.ConnectTimeout)
	defer cancel()

	tr, err := s.mgr.factory(s.name, s.cfg)
	if err != nil {
		return err
	}
	sess, err := s.client.Connect(connCtx, tr, nil)
	if err != nil {
		return fmt.Errorf("%w: server %q: %v", ErrServerConnect, s.name, err)
	}

	var tools []agent.Tool
	if s.hasStaticTools() {
		tools = s.toolsSnapshot()
	} else {
		tools, err = s.fetchTools(connCtx, sess)
		if err != nil {
			_ = sess.Close()
			return err
		}
	}

	s.mu.Lock()
	s.session = sess
	s.tools = tools
	s.ready = true
	s.mu.Unlock()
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
			sess := s.activeSession()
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
			s.ready = true
			s.mu.Unlock()
			s.notifyChanged()
		}
	}
}

func (s *managedServer) watchLoop(connected bool) {
	defer s.mgr.wg.Done()
	for {
		if connected {
			sess := s.activeSession()
			if sess != nil {
				_ = sess.Wait()
			}
			if s.mgr.ctx.Err() != nil {
				return
			}
			if sess != nil {
				_ = s.closeIfSame(sess)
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

		s.connMu.Lock()
		if s.activeSession() != nil {
			s.connMu.Unlock()
			return true
		}
		err := s.connectAndLoad(s.mgr.ctx)
		s.connMu.Unlock()

		if err == nil {
			s.mgr.logger.Info("mcp server reconnected", "server", s.name, "attempt", attempt)
			return true
		}
		s.mgr.logger.Warn("mcp server reconnect attempt failed",
			"server", s.name, "attempt", attempt, "error", err)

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

func (s *managedServer) activeSession() *sdkmcp.ClientSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.session
}

func (s *managedServer) toolsSnapshot() []agent.Tool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.tools)
}

func (s *managedServer) isReady() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ready
}

func (s *managedServer) closeSession() error {
	s.mu.Lock()
	sess := s.session
	s.session = nil
	s.ready = false
	s.mu.Unlock()
	if sess != nil {
		return sess.Close()
	}
	return nil
}

// closeIfSame 仅当当前会话仍为 expected 时才置空状态并关闭，防止并发重连时旧 watchLoop 误关新连接。
func (s *managedServer) closeIfSame(expected *sdkmcp.ClientSession) error {
	if expected == nil {
		return nil
	}
	s.mu.Lock()
	if s.session != expected {
		s.mu.Unlock()
		return nil
	}
	s.session = nil
	s.ready = false
	s.mu.Unlock()
	return expected.Close()
}
