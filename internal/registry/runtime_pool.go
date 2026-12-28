package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const runtimeDrainCloseTimeout = 5 * time.Second

type watchKind string

const (
	watchKindMain   watchKind = "main"
	watchKindPrompt watchKind = "prompt"
	watchKindSchema watchKind = "schema"
	watchKindSkill  watchKind = "skill"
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
	Namespace   string `json:"namespace"`
	Group       string `json:"group"`
	Name        string `json:"name"`
	VersionHash string `json:"version_hash"`
	CacheDir    string `json:"-"`
}

// runtimeEntry 封装单个不可变 Runtime 代际及其引用计数租约状态。
type runtimeEntry struct {
	rt             *runtime.Runtime
	gen            uint64
	configID       int64
	configSource   string
	mcpOptional    map[string]bool
	profileMCPs    map[string][]string
	skillViewDir   string
	skillCacheDirs []string
	skillRefs      []skillRef

	leaseMu   sync.Mutex
	refs      int
	retired   bool
	closed    bool
	drainedCh chan struct{}
}

func newRuntimeEntry(rt *runtime.Runtime, configID int64, configSource string) *runtimeEntry {
	return &runtimeEntry{
		rt:           rt,
		configID:     configID,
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
		onClose(e)
		close(e.drainedCh)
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
		onClose(e)
		close(e.drainedCh)
		return true
	}
	return false
}

// appSlot 持有单个业务线的串行操作锁、单调递增提交代际号、当前激活实例与同步错误信息。
type appSlot struct {
	// opMu 串行化该 app 的所有提交、启停与热切换；不得在持 stateMu 期间获取。
	opMu sync.Mutex

	// viewSeq 仅用于为视图目录生成唯一后缀，不参与代际先后裁决。
	viewSeq atomic.Uint64

	// stateMu 仅保护内存指针、epoch 与状态字段读写，持锁期间不做任何网络或磁盘 I/O。
	stateMu         sync.RWMutex
	epoch           uint64
	active          *runtimeEntry
	activeConfigID  int64
	lastReloadError string
	promptSyncError string
	schemaSyncError string
	skillSyncError  string
	watched         []listenKey
	lastSkillCheck  time.Time

	skillChecking atomic.Bool
}

func (s *appSlot) nextViewID() uint64 {
	return s.viewSeq.Add(1)
}

func (s *appSlot) currentEpoch() uint64 {
	s.stateMu.RLock()
	ep := s.epoch
	s.stateMu.RUnlock()
	return ep
}

func (s *appSlot) setReloadFailure(configID int64, msg string) {
	s.stateMu.Lock()
	s.activeConfigID = configID
	s.lastReloadError = msg
	s.stateMu.Unlock()
}

func (s *appSlot) setLastReloadError(msg string) {
	s.stateMu.Lock()
	s.lastReloadError = msg
	s.stateMu.Unlock()
}

func (s *appSlot) setSyncError(kind watchKind, msg string) {
	s.stateMu.Lock()
	switch kind {
	case watchKindPrompt:
		s.promptSyncError = msg
	case watchKindSchema:
		s.schemaSyncError = msg
	case watchKindSkill:
		s.skillSyncError = msg
	default:
		s.lastReloadError = msg
	}
	s.stateMu.Unlock()
}

func (r *AppRegistry) getSlot(appID string) *appSlot {
	r.mu.RLock()
	slot := r.apps[appID]
	r.mu.RUnlock()
	return slot
}

func (r *AppRegistry) getOrCreateSlot(appID string) *appSlot {
	r.mu.RLock()
	slot := r.apps[appID]
	r.mu.RUnlock()
	if slot != nil {
		return slot
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if slot = r.apps[appID]; slot == nil {
		slot = &appSlot{}
		r.apps[appID] = slot
	}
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
	release := func() {
		once.Do(func() {
			entry.release(r.closeRuntimeEntry)
		})
	}
	return entry, release, nil
}

type builtRuntime struct {
	entry         *runtimeEntry
	resolvedYAML  string
	skillManifest string
	watchKeys     []watchedConfig
	agents        []string
	tools         []string
}

type commitOptions struct {
	persistSnapshot     bool
	syncListeners       bool
	expectedEpoch       *uint64
	checkActiveConfigID bool
	setActiveConfig     bool
	verifyAppActive     bool
}

// commitBuiltRuntimeLocked 在调用方持有 slot.opMu 的前提下统一执行：
// 关闭检查 -> 最新业务态/代际校验 -> 写库 SetActiveConfig -> 落快照 -> 原子替换指针 -> 同步监听 -> 排空旧实例。
// 任意前置校验未通过时立即丢弃 candidate，绝不污染快照、DB active_config_id 或 Nacos 监听。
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

	if r.deps.Store != nil && (opts.verifyAppActive || opts.checkActiveConfigID) {
		curApp, err := r.deps.Store.GetApp(ctx, appID)
		if err != nil {
			r.discardBuiltRuntime(built)
			return false, mapStorageError(err)
		}
		if curApp.Status != storage.AppStatusActive {
			r.discardBuiltRuntime(built)
			return false, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
		}
		if opts.checkActiveConfigID && (curApp.ActiveConfigID == nil || *curApp.ActiveConfigID != built.entry.configID) {
			r.discardBuiltRuntime(built)
			return false, nil
		}
	}

	if opts.setActiveConfig && r.deps.Store != nil {
		if err := r.deps.Store.SetActiveConfig(ctx, appID, built.entry.configID); err != nil {
			r.discardBuiltRuntime(built)
			return false, mapStorageError(err)
		}
	}

	if opts.persistSnapshot && r.deps.Store != nil {
		snap := storage.AppSnapshot{
			AppID:         appID,
			ConfigID:      built.entry.configID,
			ResolvedYAML:  built.resolvedYAML,
			SkillManifest: built.skillManifest,
			UpdatedAt:     r.now().UTC(),
		}
		if err := r.deps.Store.UpsertSnapshot(ctx, snap); err != nil {
			slog.WarnContext(ctx, "registry: upsert app snapshot failed",
				"app_id", appID, "config_id", built.entry.configID, "error", err)
		}
	}

	r.skillCache.setSnapshotProtected(appID, built.entry.skillCacheDirs)

	slot.stateMu.Lock()
	slot.epoch++
	built.entry.gen = slot.epoch
	oldEntry := slot.active
	slot.active = built.entry
	slot.activeConfigID = built.entry.configID
	slot.lastReloadError = ""
	slot.promptSyncError = ""
	slot.schemaSyncError = ""
	slot.skillSyncError = ""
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

func (r *AppRegistry) detachActiveRuntimeLocked(slot *appSlot) {
	slot.stateMu.Lock()
	slot.epoch++
	oldEntry := slot.active
	slot.active = nil
	slot.stateMu.Unlock()

	if oldEntry != nil {
		r.retireEntry(oldEntry)
	}
}

func (r *AppRegistry) discardBuiltRuntime(built *builtRuntime) {
	if built == nil || built.entry == nil {
		return
	}
	r.closeRuntimeEntry(built.entry)
}

func (r *AppRegistry) retireEntry(entry *runtimeEntry) {
	if entry == nil {
		return
	}
	// 先登记进 r.retired 再调 retire，消除 retire 解锁后与最后一次 release 并发关闭导致条目永久残留的竞态。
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
	if entry == nil {
		return
	}
	if entry.retire(r.closeRuntimeEntry) {
		return
	}
	select {
	case <-entry.drainedCh:
		return
	case <-ctx.Done():
	}

	entry.leaseMu.Lock()
	alreadyClosed := entry.closed
	if !alreadyClosed {
		entry.closed = true
	}
	entry.leaseMu.Unlock()
	if !alreadyClosed {
		r.closeRuntimeEntry(entry)
		close(entry.drainedCh)
	}
}

func (r *AppRegistry) syncListenersForSlot(appID string, slot *appSlot, targets []watchedConfig) {
	slot.stateMu.RLock()
	oldKeys := slices.Clone(slot.watched)
	slot.stateMu.RUnlock()

	desired := make(map[listenKey]watchKind, len(targets))
	newKeys := make([]listenKey, 0, len(targets))
	for _, t := range targets {
		if _, dup := desired[t.key]; dup {
			continue
		}
		desired[t.key] = t.kind
		newKeys = append(newKeys, t.key)
	}

	for _, oldKey := range oldKeys {
		if _, keep := desired[oldKey]; !keep {
			r.hub.unsubscribe(oldKey, appID)
		}
	}
	for _, t := range targets {
		kind := desired[t.key]
		if err := r.hub.subscribe(t.key, appID, func(_ string) {
			r.triggerAsyncReload(appID, kind)
		}); err != nil {
			slog.Warn("registry: subscribe nacos config failed",
				"app_id", appID, "namespace", t.key.Namespace, "group", t.key.Group, "data_id", t.key.DataID, "error", err)
			slot.setSyncError(kind, err.Error())
		}
	}

	slot.stateMu.Lock()
	slot.watched = newKeys
	slot.stateMu.Unlock()
}

func (r *AppRegistry) triggerAsyncReload(appID string, kind watchKind) {
	// 必须在 r.mu.RLock 内确认 !r.closed 并立即 bgWG.Add(1)，防止与 CloseAll 的 bgWG.Wait() 形成竞态。
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return
	}
	r.bgWG.Add(1)
	r.mu.RUnlock()

	go func() {
		defer r.bgWG.Done()
		ctx, cancel := context.WithTimeout(r.bgCtx, 30*time.Second)
		defer cancel()
		r.reloadActiveConfig(ctx, appID, kind, false)
	}()
}

// reloadActiveConfig 执行锁外预编译与探针、锁内校验 epoch/状态并原子热切换，失败保留旧 Runtime。
func (r *AppRegistry) reloadActiveConfig(ctx context.Context, appID string, kind watchKind, forceSkillRefresh bool) {
	if r.deps.Store == nil {
		return
	}
	slot := r.getOrCreateSlot(appID)
	startEpoch := slot.currentEpoch()

	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		slot.setSyncError(kind, err.Error())
		return
	}
	if app.Status != storage.AppStatusActive || app.ActiveConfigID == nil {
		return
	}
	cfgRecord, err := r.deps.Store.GetConfig(ctx, appID, *app.ActiveConfigID)
	if err != nil {
		slot.setSyncError(kind, err.Error())
		return
	}

	// 锁外完成新 Runtime 编译与全部 optional: false MCP 探针，绝不在持锁期阻塞 I/O。
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: false,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		forceSkillRefresh:    forceSkillRefresh,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		slot.setSyncError(kind, err.Error())
		return
	}

	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	_, _ = r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		persistSnapshot:     true,
		syncListeners:       true,
		expectedEpoch:       &startEpoch,
		checkActiveConfigID: true,
		verifyAppActive:     true,
	})
}

func (r *AppRegistry) maybeTriggerSkillTTL(appID string) {
	if r.deps.SkillClient == nil {
		return
	}
	ttl := r.deps.Config.Nacos.SkillTTL
	if ttl <= 0 {
		return
	}

	// 在同一把 r.mu.RLock 内检查 closed、读取 slot 并登记 bgWG，彻底消除与 CloseAll 的 WaitGroup 竞态。
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return
	}
	slot := r.apps[appID]
	if slot == nil {
		r.mu.RUnlock()
		return
	}
	now := r.now().UTC()
	slot.stateMu.RLock()
	entry := slot.active
	lastCheck := slot.lastSkillCheck
	slot.stateMu.RUnlock()
	if entry == nil || len(entry.skillRefs) == 0 || (!lastCheck.IsZero() && now.Sub(lastCheck) < ttl) {
		r.mu.RUnlock()
		return
	}
	if !slot.skillChecking.CompareAndSwap(false, true) {
		r.mu.RUnlock()
		return
	}
	r.bgWG.Add(1)
	r.mu.RUnlock()

	refs := slices.Clone(entry.skillRefs)
	go func() {
		defer r.bgWG.Done()
		defer slot.skillChecking.Store(false)

		ctx, cancel := context.WithTimeout(r.bgCtx, 30*time.Second)
		defer cancel()

		changed := false
		for _, ref := range refs {
			ver, err := r.deps.SkillClient.ResolveVersion(ctx, ref.Namespace, ref.Group, ref.Name)
			if err != nil {
				slot.setSyncError(watchKindSkill, fmt.Sprintf("resolve skill %q version: %v", ref.Name, err))
				slot.stateMu.Lock()
				slot.lastSkillCheck = r.now().UTC()
				slot.stateMu.Unlock()
				return
			}
			if ver != ref.VersionHash {
				changed = true
			}
		}

		slot.stateMu.Lock()
		slot.lastSkillCheck = r.now().UTC()
		if !changed {
			slot.skillSyncError = ""
		}
		slot.stateMu.Unlock()

		if changed {
			// 使用 watchKindSkill，确保下载或编译失败准确写入 skill_sync_error 而非 last_reload_error。
			r.reloadActiveConfig(ctx, appID, watchKindSkill, true)
		}
	}()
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
	return &listenHub{
		client:  client,
		entries: make(map[listenKey]*listenEntry),
	}
}

func (h *listenHub) getOrCreateEntry(key listenKey) (*listenEntry, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, false
	}
	e, ok := h.entries[key]
	if !ok {
		e = &listenEntry{subs: make(map[string]func(string))}
		h.entries[key] = e
	}
	return e, true
}

func (h *listenHub) subscribe(key listenKey, appID string, cb func(string)) error {
	if h == nil || h.client == nil {
		return nil
	}
	e, ok := h.getOrCreateEntry(key)
	if !ok {
		return nil
	}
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
	if len(e.subs) == 0 && e.active {
		_ = h.client.CancelListenConfig(context.Background(), key.Namespace, key.Group, key.DataID)
		e.active = false
	}
	e.mu.Unlock()
}

func (h *listenHub) closeAll() {
	if h == nil || h.client == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	pairs := make([]struct {
		key   listenKey
		entry *listenEntry
	}, 0, len(h.entries))
	for k, e := range h.entries {
		pairs = append(pairs, struct {
			key   listenKey
			entry *listenEntry
		}{key: k, entry: e})
	}
	clear(h.entries)
	h.mu.Unlock()

	for _, p := range pairs {
		p.entry.mu.Lock()
		clear(p.entry.subs)
		if p.entry.active {
			_ = h.client.CancelListenConfig(context.Background(), p.key.Namespace, p.key.Group, p.key.DataID)
			p.entry.active = false
		}
		p.entry.mu.Unlock()
	}
}

func encodeSkillManifest(refs []skillRef) string {
	if len(refs) == 0 {
		return "[]"
	}
	raw, err := json.Marshal(refs)
	if err != nil {
		return "[]"
	}
	return string(raw)
}

func decodeSkillManifest(raw string) ([]skillRef, error) {
	if raw == "" {
		return nil, nil
	}
	var refs []skillRef
	if err := json.Unmarshal([]byte(raw), &refs); err != nil {
		return nil, err
	}
	return refs, nil
}
