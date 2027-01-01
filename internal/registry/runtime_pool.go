package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const runtimeDrainCloseTimeout = 5 * time.Second

type watchKind uint8

const (
	watchKindMain watchKind = iota
	watchKindPrompt
	watchKindSchema
	watchKindSkill
	watchKindCount
)

type listenKey struct {
	Namespace string
	Group     string
	DataID    string
}

type watchedConfig struct {
	key  listenKey
	kind watchKind
}

type skillRef struct {
	Source      string `json:"source,omitempty"`
	Namespace   string `json:"namespace,omitempty"`
	Group       string `json:"group,omitempty"`
	LocalDir    string `json:"local_dir,omitempty"`
	Name        string `json:"name"`
	VersionHash string `json:"version_hash"`
	CacheDir    string `json:"-"`
}

type mcpRef struct {
	Alias     string
	Namespace string
	MCPName   string
	Version   string
	Digest    string
}

// runtimeEntry 封装单个不可变 Runtime 代际及其引用计数租约状态。
type runtimeEntry struct {
	rt             *runtime.Runtime
	gen            uint64
	configSource   string
	mcpOptional    map[string]bool
	profileMCPs    map[string][]string
	skillViewDir   string
	skillCacheDirs []string
	skillRefs      []skillRef
	mcpRefs        []mcpRef

	leaseMu   sync.Mutex
	refs      int
	retired   bool
	closed    bool
	drainedCh chan struct{}
}

func newRuntimeEntry(rt *runtime.Runtime, configSource string) *runtimeEntry {
	return &runtimeEntry{
		rt:           rt,
		configSource: configSource,
		mcpOptional:  make(map[string]bool),
		profileMCPs:  make(map[string][]string),
		drainedCh:    make(chan struct{}),
	}
}

func (e *runtimeEntry) tryAcquire() bool {
	e.leaseMu.Lock()
	defer e.leaseMu.Unlock()
	if e.retired || e.closed {
		return false
	}
	e.refs++
	return true
}

func (e *runtimeEntry) finishClose(onClose func(*runtimeEntry)) {
	onClose(e)
	close(e.drainedCh)
}

func (e *runtimeEntry) release(onClose func(*runtimeEntry)) {
	e.leaseMu.Lock()
	if e.refs > 0 {
		e.refs--
	}
	shouldClose := e.refs == 0 && e.retired && !e.closed
	if shouldClose {
		e.closed = true
	}
	e.leaseMu.Unlock()
	if shouldClose {
		e.finishClose(onClose)
	}
}

func (e *runtimeEntry) retire(onClose func(*runtimeEntry)) bool {
	e.leaseMu.Lock()
	e.retired = true
	shouldClose := e.refs == 0 && !e.closed
	if shouldClose {
		e.closed = true
	}
	e.leaseMu.Unlock()
	if shouldClose {
		e.finishClose(onClose)
	}
	return shouldClose
}

// appSlot 持有单个业务线的串行操作锁、单调递增提交代际号、当前激活实例与同步错误信息。
type appSlot struct {
	// opMu 串行化该 app 的所有提交、启停与热切换；不得在持 stateMu 期间获取。
	opMu sync.Mutex

	// viewSeq 仅用于为视图目录生成唯一后缀，不参与代际先后裁决。
	viewSeq atomic.Uint64

	// stateMu 仅保护内存指针、epoch 与状态字段读写，持锁期间不做任何网络或磁盘 I/O。
	stateMu        sync.RWMutex
	app            storage.App
	cfg            storage.AppConfig
	hasCfg         bool
	epoch          uint64
	active         *runtimeEntry
	syncErrors     [watchKindCount]string
	watched        []listenKey
	lastSkillCheck time.Time
	lastMCPCheck   time.Time

	skillChecking atomic.Bool
	mcpChecking   atomic.Bool
}

func (s *appSlot) nextViewID() uint64 { return s.viewSeq.Add(1) }

func (s *appSlot) currentEpoch() uint64 {
	s.stateMu.RLock()
	ep := s.epoch
	s.stateMu.RUnlock()
	return ep
}

func (s *appSlot) setSyncError(kind watchKind, msg string) {
	if kind >= watchKindCount {
		kind = watchKindMain
	}
	s.stateMu.Lock()
	s.syncErrors[kind] = msg
	s.stateMu.Unlock()
}

func (r *AppRegistry) getSlot(appID string) *appSlot {
	r.mu.RLock()
	slot := r.apps[appID]
	r.mu.RUnlock()
	return slot
}

func (r *AppRegistry) getOrCreateSlot(appID string) *appSlot {
	if slot := r.getSlot(appID); slot != nil {
		return slot
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if slot := r.apps[appID]; slot != nil {
		return slot
	}
	slot := &appSlot{}
	r.apps[appID] = slot
	return slot
}

func (r *AppRegistry) acquireEntry(appID string) (*runtimeEntry, func(), error) {
	slot := r.getSlot(appID)
	if slot == nil {
		return nil, nil, fmt.Errorf("%w: app %q has no active runtime", ErrNotReady, appID)
	}
	slot.stateMu.RLock()
	entry := slot.active
	ok := entry != nil && entry.rt != nil && entry.tryAcquire()
	slot.stateMu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("%w: app %q has no active runtime", ErrNotReady, appID)
	}
	var once sync.Once
	return entry, func() { once.Do(func() { entry.release(r.closeRuntimeEntry) }) }, nil
}

type builtRuntime struct {
	entry             *runtimeEntry
	watchKeys         []watchedConfig
	agents            []string
	tools             []string
	syncSandboxSkills bool
	sandboxSyncDirs   []string
}

type commitOptions struct {
	syncListeners bool
	expectedEpoch *uint64
}

// commitBuiltRuntimeLocked 在调用方持有 slot.opMu 的前提下统一执行：
// 关闭检查 -> 代际校验 -> 沙箱只读 Skill 同步 -> 原子替换指针 -> 同步监听 -> 排空旧实例。
func (r *AppRegistry) commitBuiltRuntimeLocked(
	ctx context.Context,
	slot *appSlot,
	appID string,
	built *builtRuntime,
	opts commitOptions,
) (bool, error) {
	if r.isClosed() {
		r.discardBuiltRuntime(built)
		return false, ErrNotReady
	}
	if opts.expectedEpoch != nil && slot.currentEpoch() != *opts.expectedEpoch {
		r.discardBuiltRuntime(built)
		return false, nil
	}
	// 在 Runtime 编译与 MCP 探针全部通过、且代际校验确认未被并发更新取代后，再串行同步远端 S3 Skill，
	// 防止失败构建污染线上 /official 目录或并发热更新发生乱序覆盖。
	if built.syncSandboxSkills {
		if syncer, ok := r.deps.WorkspaceProvider.(appSkillSyncer); ok {
			if err := syncer.SyncAppSkills(ctx, appID, built.sandboxSyncDirs); err != nil {
				r.discardBuiltRuntime(built)
				return false, fmt.Errorf("%w: sync app skills to sandbox: %v", errSandboxSkillSync, err)
			}
		}
	}

	r.skillCache.setSnapshotProtected(appID, built.entry.skillCacheDirs)

	slot.stateMu.Lock()
	slot.epoch++
	built.entry.gen = slot.epoch
	oldEntry := slot.active
	slot.active = built.entry
	slot.syncErrors = [watchKindCount]string{}
	slot.lastSkillCheck = r.now().UTC()
	slot.stateMu.Unlock()

	if opts.syncListeners {
		r.syncListenersForSlot(appID, slot, built.watchKeys)
	}
	if oldEntry != nil {
		r.retireEntry(oldEntry)
	}
	return true, nil
}

func (r *AppRegistry) discardBuiltRuntime(built *builtRuntime) {
	if built != nil && built.entry != nil {
		r.closeRuntimeEntry(built.entry)
	}
}

func (r *AppRegistry) retireEntry(entry *runtimeEntry) {
	if entry == nil {
		return
	}
	// 先登记进 r.retired 再调 retire，消除并发最后一次 release 导致条目残留的竞态。
	r.mu.Lock()
	r.retired[entry] = struct{}{}
	r.mu.Unlock()
	entry.retire(r.closeRuntimeEntry)
}

func (r *AppRegistry) closeRuntimeEntry(entry *runtimeEntry) {
	if entry == nil {
		return
	}
	if entry.rt != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), runtimeDrainCloseTimeout)
		_ = entry.rt.Close(closeCtx)
		cancel()
	}
	if entry.skillViewDir != "" {
		_ = removeReadOnlyPath(entry.skillViewDir)
	}
	if len(entry.skillCacheDirs) > 0 {
		r.skillCache.releaseCacheDirs(entry.skillCacheDirs)
	}
	r.mu.Lock()
	delete(r.retired, entry)
	r.mu.Unlock()
}

func (r *AppRegistry) forceCloseEntry(ctx context.Context, entry *runtimeEntry) {
	if entry == nil || entry.retire(r.closeRuntimeEntry) {
		return
	}
	select {
	case <-entry.drainedCh:
		return
	case <-ctx.Done():
	}
	entry.leaseMu.Lock()
	shouldClose := !entry.closed
	if shouldClose {
		entry.closed = true
	}
	entry.leaseMu.Unlock()
	if shouldClose {
		entry.finishClose(r.closeRuntimeEntry)
	}
}

func (r *AppRegistry) syncListenersForSlot(appID string, slot *appSlot, targets []watchedConfig) {
	slot.stateMu.RLock()
	oldKeys := slices.Clone(slot.watched)
	slot.stateMu.RUnlock()

	desired := make(map[listenKey]watchKind, len(targets))
	newKeys := make([]listenKey, 0, len(targets))
	for _, t := range targets {
		if _, dup := desired[t.key]; !dup {
			desired[t.key] = t.kind
			newKeys = append(newKeys, t.key)
		}
	}

	for _, oldKey := range oldKeys {
		if _, keep := desired[oldKey]; !keep {
			r.hub.unsubscribe(oldKey, appID)
		}
	}
	for _, key := range newKeys {
		kind := desired[key]
		if err := r.hub.subscribe(key, appID, func(_ string) {
			r.triggerAsyncReload(appID, kind)
		}); err != nil {
			slog.Warn("registry: subscribe nacos config failed",
				"app_id", appID, "namespace", key.Namespace, "group", key.Group, "data_id", key.DataID, "error", err)
			slot.setSyncError(kind, err.Error())
		}
	}

	slot.stateMu.Lock()
	slot.watched = newKeys
	slot.stateMu.Unlock()
}

// spawnBg 在 r.mu.RLock 下统一检查 !r.closed、执行可选前置守卫并登记 bgWG，消除与 CloseAll 的竞态。
func (r *AppRegistry) spawnBg(timeout time.Duration, guard func() bool, fn func(ctx context.Context)) bool {
	r.mu.RLock()
	if r.closed || (guard != nil && !guard()) {
		r.mu.RUnlock()
		return false
	}
	r.bgWG.Add(1)
	r.mu.RUnlock()

	go func() {
		defer r.bgWG.Done()
		ctx, cancel := context.WithTimeout(r.bgCtx, timeout)
		defer cancel()
		fn(ctx)
	}()
	return true
}

func (r *AppRegistry) triggerAsyncReload(appID string, kind watchKind) {
	r.spawnBg(30*time.Second, nil, func(ctx context.Context) {
		r.reloadActiveConfig(ctx, appID, kind, false)
	})
}

var errSandboxSkillSync = errors.New("registry: sandbox skill sync failed")

// skillSandboxDirProvider 由支持只读技能目录的 WorkspaceProvider 可选实现（例如本地 /skills、ShellBerth /official）。
type skillSandboxDirProvider interface {
	SkillSandboxDir() string
}

// appSkillSyncer 由需要主动向远端同步只读技能目录的 WorkspaceProvider 可选实现（例如 ShellBerth S3 /official 同步）。
type appSkillSyncer interface {
	SyncAppSkills(ctx context.Context, appID string, sourceDirs []string) error
}

// reloadActiveConfig 执行锁外预编译与探针、锁内校验 epoch 并原子热切换，失败保留旧 Runtime。
func (r *AppRegistry) reloadActiveConfig(ctx context.Context, appID string, kind watchKind, forceSkillRefresh bool) {
	slot := r.getSlot(appID)
	if slot == nil {
		return
	}
	slot.stateMu.RLock()
	app, cfgRecord, hasCfg := slot.app, slot.cfg, slot.hasCfg
	slot.stateMu.RUnlock()
	if !hasCfg || app.Status != storage.AppStatusActive {
		return
	}
	startEpoch := slot.currentEpoch()

	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		probeRequiredMCPs: true,
		allowSkillFetch:   true,
		forceSkillRefresh: forceSkillRefresh,
		viewID:            slot.nextViewID(),
		configSource:      configSourceLive,
	})
	if err != nil {
		slot.setSyncError(kind, err.Error())
		return
	}

	slot.opMu.Lock()
	_, commitErr := r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		syncListeners: true,
		expectedEpoch: &startEpoch,
	})
	slot.opMu.Unlock()
	if commitErr != nil {
		slot.setSyncError(kind, commitErr.Error())
		if errors.Is(commitErr, errSandboxSkillSync) && kind != watchKindSkill {
			slot.setSyncError(watchKindSkill, commitErr.Error())
		}
	}
}

func (r *AppRegistry) maybeTriggerSkillTTL(appID string) {
	triggerTTLCheck(
		r, appID, r.deps.Config.Nacos.SkillTTL, watchKindSkill, true,
		func(slot *appSlot) (*time.Time, *atomic.Bool) { return &slot.lastSkillCheck, &slot.skillChecking },
		func(entry *runtimeEntry) []skillRef { return entry.skillRefs },
		func(ctx context.Context, ref skillRef) (bool, error) {
			if ref.Source == skillSourceLocal {
				ver, err := hashLocalSkillDir(ref.LocalDir)
				if err != nil {
					return false, fmt.Errorf("hash local skill %q: %v", ref.Name, err)
				}
				return ver != ref.VersionHash, nil
			}
			if r.deps.SkillClient == nil {
				return false, nil
			}
			ver, err := r.deps.SkillClient.ResolveVersion(ctx, ref.Namespace, ref.Group, ref.Name)
			if err != nil {
				return false, fmt.Errorf("resolve skill %q version: %v", ref.Name, err)
			}
			return ver != ref.VersionHash, nil
		},
	)
}

func (r *AppRegistry) maybeTriggerMCPTTL(appID string) {
	if r.deps.MCPClient == nil {
		return
	}
	triggerTTLCheck(
		r, appID, r.deps.Config.Nacos.MCPTTL, watchKindSchema, false,
		func(slot *appSlot) (*time.Time, *atomic.Bool) { return &slot.lastMCPCheck, &slot.mcpChecking },
		func(entry *runtimeEntry) []mcpRef { return entry.mcpRefs },
		func(ctx context.Context, ref mcpRef) (bool, error) {
			detail, err := r.deps.MCPClient.GetMCPServer(ctx, ref.Namespace, ref.MCPName, ref.Version)
			if err != nil {
				return false, fmt.Errorf("resolve mcp %q (%s): %v", ref.Alias, ref.MCPName, err)
			}
			return detail.Digest != ref.Digest, nil
		},
	)
}

// triggerTTLCheck 统一调度 Skill 与 MCP Registry 的 stale-while-revalidate 后台 TTL 检查，避免重复样板。
func triggerTTLCheck[T any](
	r *AppRegistry,
	appID string,
	ttl time.Duration,
	kind watchKind,
	forceSkillRefresh bool,
	slotMeta func(*appSlot) (*time.Time, *atomic.Bool),
	extractRefs func(*runtimeEntry) []T,
	checkOne func(context.Context, T) (changed bool, err error),
) {
	if ttl <= 0 {
		return
	}
	var (
		slot  *appSlot
		refs  []T
		last  *time.Time
		guard *atomic.Bool
	)
	r.spawnBg(30*time.Second, func() bool {
		slot = r.apps[appID]
		if slot == nil {
			return false
		}
		last, guard = slotMeta(slot)
		slot.stateMu.RLock()
		entry, lastCheck := slot.active, *last
		slot.stateMu.RUnlock()
		if entry == nil {
			return false
		}
		rawRefs := extractRefs(entry)
		if len(rawRefs) == 0 || (!lastCheck.IsZero() && r.now().UTC().Sub(lastCheck) < ttl) {
			return false
		}
		if !guard.CompareAndSwap(false, true) {
			return false
		}
		refs = slices.Clone(rawRefs)
		return true
	}, func(ctx context.Context) {
		defer guard.Store(false)

		changed := false
		for _, ref := range refs {
			diff, err := checkOne(ctx, ref)
			if err != nil {
				slot.stateMu.Lock()
				slot.syncErrors[kind] = err.Error()
				*last = r.now().UTC()
				slot.stateMu.Unlock()
				return
			}
			if diff {
				changed = true
			}
		}

		slot.stateMu.Lock()
		*last = r.now().UTC()
		pendingErr := slot.syncErrors[kind] != ""
		if !changed && !pendingErr {
			slot.syncErrors[kind] = ""
		}
		slot.stateMu.Unlock()

		if changed || pendingErr {
			r.reloadActiveConfig(ctx, appID, kind, forceSkillRefresh)
		}
	})
}

func (r *AppRegistry) refreshAppMCPNow(ctx context.Context, appID string) error {
	slot := r.getSlot(appID)
	if slot == nil {
		return fmt.Errorf("%w: app %q", ErrNotFound, appID)
	}
	slot.stateMu.RLock()
	app, cfgRecord, hasCfg := slot.app, slot.cfg, slot.hasCfg
	slot.stateMu.RUnlock()
	if !hasCfg || app.Status != storage.AppStatusActive {
		return nil
	}
	startEpoch := slot.currentEpoch()

	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		probeRequiredMCPs: true,
		allowSkillFetch:   true,
		viewID:            slot.nextViewID(),
		configSource:      configSourceLive,
	})
	if err != nil {
		slot.setSyncError(watchKindSchema, err.Error())
		return err
	}

	slot.opMu.Lock()
	_, commitErr := r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		syncListeners: true,
		expectedEpoch: &startEpoch,
	})
	slot.opMu.Unlock()
	if commitErr != nil {
		slot.setSyncError(watchKindSchema, commitErr.Error())
		return commitErr
	}
	slot.stateMu.Lock()
	slot.lastMCPCheck = r.now().UTC()
	slot.syncErrors[watchKindSchema] = ""
	slot.stateMu.Unlock()
	return nil
}

// listenEntry 串行化单个 listenKey 对应的底层 ListenConfig/CancelListenConfig 生命周期，
// 消除多业务并发首次订阅失败漏监听以及与 closeAll 并发时的孤儿监听竞态。
type listenEntry struct {
	mu     sync.Mutex
	active bool
	subs   map[string]func(string)
}

type listenHub struct {
	client ConfigClient

	mu      sync.Mutex
	closed  bool
	entries map[listenKey]*listenEntry
}

func newListenHub(client ConfigClient) *listenHub {
	return &listenHub{client: client, entries: make(map[listenKey]*listenEntry)}
}

func (h *listenHub) subscribe(key listenKey, appID string, cb func(string)) error {
	if h == nil || h.client == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	e, ok := h.entries[key]
	if !ok {
		e = &listenEntry{subs: make(map[string]func(string))}
		h.entries[key] = e
	}
	h.mu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()

	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil
	}

	if !e.active {
		if err := h.client.ListenConfig(context.Background(), key.Namespace, key.Group, key.DataID, func(content string) {
			h.dispatch(key, content)
		}); err != nil {
			return err
		}
		e.active = true
	}
	e.subs[appID] = cb
	return nil
}

func (h *listenHub) dispatch(key listenKey, content string) {
	h.mu.Lock()
	e := h.entries[key]
	h.mu.Unlock()
	if e == nil {
		return
	}
	e.mu.Lock()
	callbacks := make([]func(string), 0, len(e.subs))
	for _, cb := range e.subs {
		callbacks = append(callbacks, cb)
	}
	e.mu.Unlock()
	for _, cb := range callbacks {
		cb(content)
	}
}

func (h *listenHub) cancelEntryLocked(key listenKey, e *listenEntry) {
	if e.active {
		_ = h.client.CancelListenConfig(context.Background(), key.Namespace, key.Group, key.DataID)
		e.active = false
	}
}

func (h *listenHub) unsubscribe(key listenKey, appID string) {
	if h == nil || h.client == nil {
		return
	}
	h.mu.Lock()
	e := h.entries[key]
	h.mu.Unlock()
	if e == nil {
		return
	}
	e.mu.Lock()
	delete(e.subs, appID)
	if len(e.subs) == 0 {
		h.cancelEntryLocked(key, e)
	}
	e.mu.Unlock()
}

func (h *listenHub) closeAll() {
	if h == nil || h.client == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	snapshot := maps.Clone(h.entries)
	clear(h.entries)
	h.mu.Unlock()

	for k, e := range snapshot {
		e.mu.Lock()
		clear(e.subs)
		h.cancelEntryLocked(k, e)
		e.mu.Unlock()
	}
}
