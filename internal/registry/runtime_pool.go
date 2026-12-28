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
	configSource   string // "live" | "snapshot"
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

func newRuntimeEntry(rt *runtime.Runtime, gen uint64, configID int64, configSource string) *runtimeEntry {
	return &runtimeEntry{
		rt:           rt,
		gen:          gen,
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

// appSlot 持有单个业务线的串行操作锁、当前激活代际与同步错误信息。
type appSlot struct {
	// opMu 串行化该 app 的所有写操作与热重载；不得在持 stateMu 期间获取。
	opMu sync.Mutex

	genSeq atomic.Uint64

	// stateMu 仅保护内存指针与状态字段读写，持锁期间不做任何网络或磁盘 I/O。
	stateMu         sync.RWMutex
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

func (s *appSlot) nextGen() uint64 {
	return s.genSeq.Add(1)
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
	default:
		s.lastReloadError = msg
	}
	s.stateMu.Unlock()
}

func (s *appSlot) setSkillSyncError(msg string) {
	s.stateMu.Lock()
	s.skillSyncError = msg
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

func (r *AppRegistry) commitBuiltRuntime(ctx context.Context, slot *appSlot, appID string, built *builtRuntime, persistSnapshot bool) {
	if persistSnapshot && r.deps.Store != nil {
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

	// 仅在真正切换进激活槽位前更新快照保护集合，确保旧快照引用的本地 Skill 缓存不被过早回收。
	r.skillCache.setSnapshotProtected(appID, built.entry.skillCacheDirs)

	slot.stateMu.Lock()
	oldEntry := slot.active
	if oldEntry != nil && built.entry.gen < oldEntry.gen {
		slot.stateMu.Unlock()
		r.discardBuiltRuntime(built)
		return
	}
	slot.active = built.entry
	slot.activeConfigID = built.entry.configID
	slot.lastReloadError = ""
	slot.promptSyncError = ""
	slot.schemaSyncError = ""
	slot.skillSyncError = ""
	slot.lastSkillCheck = r.now().UTC()
	slot.stateMu.Unlock()

	if oldEntry != nil {
		r.retireEntry(oldEntry)
	}
}

func (r *AppRegistry) detachActiveRuntime(slot *appSlot) {
	slot.stateMu.Lock()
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
	closedNow := entry.retire(r.closeRuntimeEntry)
	if !closedNow {
		r.mu.Lock()
		r.retired = append(r.retired, entry)
		r.mu.Unlock()
	}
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
	r.retired = slices.DeleteFunc(r.retired, func(cand *runtimeEntry) bool {
		return cand == entry
	})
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
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return
	}

	r.bgWG.Add(1)
	go func() {
		defer r.bgWG.Done()
		ctx, cancel := context.WithTimeout(r.bgCtx, 30*time.Second)
		defer cancel()
		r.reloadActiveConfig(ctx, appID, kind, false)
	}()
}

// reloadActiveConfig 执行锁外预编译与探针、锁内校验代际号并原子热切换，失败保留旧 Runtime。
func (r *AppRegistry) reloadActiveConfig(ctx context.Context, appID string, kind watchKind, forceSkillRefresh bool) {
	if r.deps.Store == nil {
		return
	}
	slot := r.getOrCreateSlot(appID)
	slot.stateMu.RLock()
	beforeGen := uint64(0)
	if slot.active != nil {
		beforeGen = slot.active.gen
	}
	slot.stateMu.RUnlock()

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
	candidateGen := slot.nextGen()
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: false,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		forceSkillRefresh:    forceSkillRefresh,
		gen:                  candidateGen,
		configSource:         "live",
	})
	if err != nil {
		slot.setSyncError(kind, err.Error())
		return
	}

	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		r.discardBuiltRuntime(built)
		return
	}

	// 校验期间是否已被更新的代际（如人工 ActivateConfig / PatchApp）覆盖，防止乱序回退。
	slot.stateMu.RLock()
	curGen := uint64(0)
	if slot.active != nil {
		curGen = slot.active.gen
	}
	slot.stateMu.RUnlock()
	if curGen > beforeGen && curGen > candidateGen {
		r.discardBuiltRuntime(built)
		return
	}

	r.commitBuiltRuntime(ctx, slot, appID, built, true)
	r.syncListenersForSlot(appID, slot, built.watchKeys)
}

func (r *AppRegistry) maybeTriggerSkillTTL(appID string) {
	if r.deps.SkillClient == nil {
		return
	}
	ttl := r.deps.Config.Nacos.SkillTTL
	if ttl <= 0 {
		return
	}
	r.mu.RLock()
	closed := r.closed
	slot := r.apps[appID]
	r.mu.RUnlock()
	if closed || slot == nil {
		return
	}

	now := r.now().UTC()
	slot.stateMu.RLock()
	entry := slot.active
	lastCheck := slot.lastSkillCheck
	slot.stateMu.RUnlock()
	if entry == nil || len(entry.skillRefs) == 0 {
		return
	}
	if !lastCheck.IsZero() && now.Sub(lastCheck) < ttl {
		return
	}
	if !slot.skillChecking.CompareAndSwap(false, true) {
		return
	}

	refs := slices.Clone(entry.skillRefs)
	r.bgWG.Add(1)
	go func() {
		defer r.bgWG.Done()
		defer slot.skillChecking.Store(false)

		ctx, cancel := context.WithTimeout(r.bgCtx, 30*time.Second)
		defer cancel()

		changed := false
		for _, ref := range refs {
			ver, err := r.deps.SkillClient.ResolveVersion(ctx, ref.Namespace, ref.Group, ref.Name)
			if err != nil {
				slot.setSkillSyncError(fmt.Sprintf("resolve skill %q version: %v", ref.Name, err))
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
		slot.skillSyncError = ""
		slot.stateMu.Unlock()

		if changed {
			r.reloadActiveConfig(ctx, appID, watchKindMain, true)
		}
	}()
}

// listenHub 按 (namespace, group, dataID) 复用底层 ConfigClient.ListenConfig，
// 通过订阅引用计数避免多业务共享同一 DataID 时单个业务退订误取消全局监听。
type listenHub struct {
	client ConfigClient

	mu   sync.Mutex
	subs map[listenKey]map[string]func(string)
}

func newListenHub(client ConfigClient) *listenHub {
	return &listenHub{
		client: client,
		subs:   make(map[listenKey]map[string]func(string)),
	}
}

func (h *listenHub) subscribe(key listenKey, appID string, cb func(string)) error {
	if h == nil || h.client == nil {
		return nil
	}
	h.mu.Lock()
	appMap, exists := h.subs[key]
	if !exists {
		appMap = make(map[string]func(string))
		h.subs[key] = appMap
	}
	appMap[appID] = cb
	needListen := !exists
	h.mu.Unlock()

	if !needListen {
		return nil
	}
	if err := h.client.ListenConfig(context.Background(), key.Namespace, key.Group, key.DataID, func(content string) {
		h.dispatch(key, content)
	}); err != nil {
		h.mu.Lock()
		if m, ok := h.subs[key]; ok {
			delete(m, appID)
			if len(m) == 0 {
				delete(h.subs, key)
			}
		}
		h.mu.Unlock()
		return err
	}
	return nil
}

func (h *listenHub) dispatch(key listenKey, content string) {
	h.mu.Lock()
	appMap := h.subs[key]
	callbacks := make([]func(string), 0, len(appMap))
	for _, cb := range appMap {
		callbacks = append(callbacks, cb)
	}
	h.mu.Unlock()

	for _, cb := range callbacks {
		cb(content)
	}
}

func (h *listenHub) unsubscribe(key listenKey, appID string) {
	if h == nil || h.client == nil {
		return
	}
	h.mu.Lock()
	appMap, exists := h.subs[key]
	if !exists {
		h.mu.Unlock()
		return
	}
	delete(appMap, appID)
	needCancel := len(appMap) == 0
	if needCancel {
		delete(h.subs, key)
	}
	h.mu.Unlock()

	if needCancel {
		_ = h.client.CancelListenConfig(context.Background(), key.Namespace, key.Group, key.DataID)
	}
}

func (h *listenHub) closeAll() {
	if h == nil || h.client == nil {
		return
	}
	h.mu.Lock()
	keys := make([]listenKey, 0, len(h.subs))
	for k := range h.subs {
		keys = append(keys, k)
	}
	clear(h.subs)
	h.mu.Unlock()

	for _, k := range keys {
		_ = h.client.CancelListenConfig(context.Background(), k.Namespace, k.Group, k.DataID)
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
