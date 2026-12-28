package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sync/singleflight"

	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

// skillCache 管理宿主机全局去重只读 Skill 缓存目录、并发 singleflight 下载去重、
// 按业务代际构建硬链接只读视图以及基于引用计数与快照保护的旧版本缓存回收。
type skillCache struct {
	baseDir string
	client  SkillRegistryClient
	sf      singleflight.Group

	mu                sync.Mutex
	refs              map[string]int                 // key: cacheDir（活跃/排空中 Runtime 引用计数）
	pins              map[string]int                 // key: cacheDir（构建期临时防 GC 保护计数）
	pendingDelete     map[string]struct{}            // key: cacheDir（曾触发 GC 但因 pin 延后的目录）
	snapshotProtected map[string]map[string]struct{} // key: appID -> set(cacheDir)
	latestVersion     map[string]string              // key: ns\x00group\x00skill -> last resolved versionHash
}

func newSkillCache(baseDir string, client SkillRegistryClient) *skillCache {
	return &skillCache{
		baseDir:           strings.TrimSpace(baseDir),
		client:            client,
		refs:              make(map[string]int),
		pins:              make(map[string]int),
		pendingDelete:     make(map[string]struct{}),
		snapshotProtected: make(map[string]map[string]struct{}),
		latestVersion:     make(map[string]string),
	}
}

func skillCoordKey(ns, group, name string) string {
	return ns + "\x00" + group + "\x00" + name
}

func (c *skillCache) skillDirPath(ns, group, name, versionHash string) string {
	return filepath.Join(
		c.baseDir,
		"skills",
		encodeCacheSegment(ns),
		encodeCacheSegment(group),
		encodeCacheSegment(name),
		encodeCacheSegment(versionHash),
	)
}

func (c *skillCache) viewDirPath(appID string, gen uint64) string {
	return filepath.Join(
		c.baseDir,
		"views",
		encodeCacheSegment(appID),
		fmt.Sprintf("gen-%d", gen),
	)
}

func (c *skillCache) knownVersion(ns, group, name string) (string, bool) {
	c.mu.Lock()
	ver, ok := c.latestVersion[skillCoordKey(ns, group, name)]
	c.mu.Unlock()
	return ver, ok
}

// ensureCached 确保指定 (namespace, group, skillName, versionHash) 已落盘至宿主机去重只读缓存，
// 并使用 singleflight 消除并发重复下载（单个调用方取消不连累同 flight 的其他并发调用方）。
func (c *skillCache) ensureCached(ctx context.Context, ns, group, name, versionHash string) (string, error) {
	dir, unpin, err := c.ensureCachedPinned(ctx, ns, group, name, versionHash)
	if err != nil {
		return "", err
	}
	unpin()
	return dir, nil
}

// ensureCachedPinned 在缓存命中或下载完成后在 c.mu 下立即加一次临时引用（pin），
// 防止在 buildAppView 建立正式引用前被并发 GC 删掉目录；调用方必须在完成后执行 unpin。
func (c *skillCache) ensureCachedPinned(ctx context.Context, ns, group, name, versionHash string) (string, func(), error) {
	if c.baseDir == "" {
		return "", nil, fmt.Errorf("%w: nacos cacheDir is empty", ErrConfigValidation)
	}
	targetDir := c.skillDirPath(ns, group, name, versionHash)
	if c.tryPinExisting(targetDir, ns, group, name, versionHash) {
		return targetDir, func() { c.unpinDir(targetDir) }, nil
	}
	if c.client == nil {
		return "", nil, fmt.Errorf("%w: skill %q (%s/%s@%s) missing from local cache and skill client is nil",
			ErrConfigValidation, name, ns, group, versionHash)
	}

	sfKey := ns + "\x00" + group + "\x00" + name + "\x00" + versionHash
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		if info, statErr := os.Stat(targetDir); statErr == nil && info.IsDir() {
			return targetDir, nil
		}
		if err := os.MkdirAll(filepath.Dir(targetDir), 0o755); err != nil {
			return "", fmt.Errorf("registry: mkdir skill parent: %w", err)
		}
		tmpRoot := filepath.Join(c.baseDir, "tmp")
		if err := os.MkdirAll(tmpRoot, 0o755); err != nil {
			return "", fmt.Errorf("registry: mkdir skill tmp root: %w", err)
		}
		tmpDir, err := os.MkdirTemp(tmpRoot, "dl-*")
		if err != nil {
			return "", fmt.Errorf("registry: create skill temp dir: %w", err)
		}
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = removeReadOnlyPath(tmpDir)
			}
		}()

		// 与单个调用方的取消解耦，防止一个等待者取消连累同 flight 下的其他并发等待者。
		dlCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		if err := c.client.DownloadSkill(dlCtx, ns, group, name, versionHash, tmpDir); err != nil {
			return "", err
		}
		if err := validateExtractedDirNoEscape(tmpDir); err != nil {
			return "", err
		}
		// macOS/POSIX 跨父目录 rename 目录时内核需更新其 ".." 条目，故先锁定子项只读，rename 后再锁顶层目录为 0555。
		if err := makeTreeReadOnly(tmpDir, false); err != nil {
			return "", fmt.Errorf("registry: chmod skill cache read-only: %w", err)
		}
		if err := os.Rename(tmpDir, targetDir); err != nil {
			// 并发进程可能恰好完成了同版本落盘，若目标已存在则直接复用。
			if info, statErr := os.Stat(targetDir); statErr == nil && info.IsDir() {
				return targetDir, nil
			}
			return "", fmt.Errorf("registry: commit skill cache dir: %w", err)
		}
		if err := os.Chmod(targetDir, 0o555); err != nil {
			return "", fmt.Errorf("registry: lock skill cache root read-only: %w", err)
		}
		cleanupTmp = false
		return targetDir, nil
	})

	select {
	case <-ctx.Done():
		return "", nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return "", nil, res.Err
		}
		dir := res.Val.(string)
		c.mu.Lock()
		c.pins[dir]++
		delete(c.pendingDelete, dir)
		c.latestVersion[skillCoordKey(ns, group, name)] = versionHash
		c.mu.Unlock()
		return dir, func() { c.unpinDir(dir) }, nil
	}
}

func (c *skillCache) tryPinExisting(targetDir, ns, group, name, versionHash string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if info, err := os.Stat(targetDir); err == nil && info.IsDir() {
		c.pins[targetDir]++
		delete(c.pendingDelete, targetDir)
		c.latestVersion[skillCoordKey(ns, group, name)] = versionHash
		return true
	}
	return false
}

func (c *skillCache) unpinDir(dir string) {
	shouldDelete := false
	c.mu.Lock()
	if c.pins[dir] > 1 {
		c.pins[dir]--
	} else {
		delete(c.pins, dir)
		if _, pending := c.pendingDelete[dir]; pending && c.refs[dir] == 0 && !c.isSnapshotProtectedLocked(dir) {
			delete(c.pendingDelete, dir)
			shouldDelete = true
		}
	}
	c.mu.Unlock()
	if shouldDelete {
		c.evictKnownVersionByDir(dir)
		_ = removeReadOnlyPath(dir)
	}
}

// buildAppView 在同文件系统下使用硬链接树（失败回退只读拷贝）拼装单业务不可变只读视图，
// 同时递增对应去重缓存目录的内存引用计数。
func (c *skillCache) buildAppView(appID string, gen uint64, refs []skillRef) (viewDir string, cacheDirs []string, err error) {
	if len(refs) == 0 {
		return "", nil, nil
	}
	if c.baseDir == "" {
		return "", nil, fmt.Errorf("%w: nacos cacheDir is empty", ErrConfigValidation)
	}
	viewDir = c.viewDirPath(appID, gen)
	if err := os.MkdirAll(filepath.Dir(viewDir), 0o755); err != nil {
		return "", nil, fmt.Errorf("registry: mkdir view parent: %w", err)
	}
	_ = removeReadOnlyPath(viewDir)
	if err := os.MkdirAll(viewDir, 0o755); err != nil {
		return "", nil, fmt.Errorf("registry: mkdir view dir: %w", err)
	}

	cleanupOnErr := func() {
		_ = removeReadOnlyPath(viewDir)
		if len(cacheDirs) > 0 {
			c.releaseCacheDirs(cacheDirs)
		}
	}

	for _, ref := range refs {
		if !validSkillDirName(ref.Name) {
			cleanupOnErr()
			return "", nil, fmt.Errorf("%w: invalid skill name %q", ErrConfigValidation, ref.Name)
		}
		dstSkillDir := filepath.Join(viewDir, ref.Name)
		if err := linkOrCopyTreeReadOnly(ref.CacheDir, dstSkillDir); err != nil {
			cleanupOnErr()
			return "", nil, fmt.Errorf("registry: assemble skill view for %q: %w", ref.Name, err)
		}
		c.retainCacheDir(ref.CacheDir)
		cacheDirs = append(cacheDirs, ref.CacheDir)
	}

	if err := makeTreeReadOnly(viewDir, true); err != nil {
		cleanupOnErr()
		return "", nil, fmt.Errorf("registry: lock view dir read-only: %w", err)
	}
	return viewDir, cacheDirs, nil
}

func (c *skillCache) retainCacheDir(dir string) {
	c.mu.Lock()
	c.refs[dir]++
	delete(c.pendingDelete, dir)
	c.mu.Unlock()
}

func (c *skillCache) releaseCacheDirs(dirs []string) {
	var toRemove []string
	c.mu.Lock()
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		if c.refs[dir] > 1 {
			c.refs[dir]--
			continue
		}
		delete(c.refs, dir)
		if !c.isSnapshotProtectedLocked(dir) {
			if c.pins[dir] > 0 {
				c.pendingDelete[dir] = struct{}{}
			} else {
				toRemove = append(toRemove, dir)
			}
		}
	}
	c.mu.Unlock()

	for _, dir := range toRemove {
		c.evictKnownVersionByDir(dir)
		_ = removeReadOnlyPath(dir)
	}
}

func (c *skillCache) evictKnownVersionByDir(dir string) {
	c.mu.Lock()
	for k, ver := range c.latestVersion {
		parts := strings.Split(k, "\x00")
		if len(parts) == 3 && c.skillDirPath(parts[0], parts[1], parts[2], ver) == dir {
			delete(c.latestVersion, k)
		}
	}
	c.mu.Unlock()
}

func (c *skillCache) setSnapshotProtected(appID string, dirs []string) {
	var toRemove []string
	c.mu.Lock()
	prev := c.snapshotProtected[appID]
	next := make(map[string]struct{}, len(dirs))
	for _, d := range dirs {
		if d != "" {
			next[d] = struct{}{}
			delete(c.pendingDelete, d)
		}
	}
	if len(next) == 0 {
		delete(c.snapshotProtected, appID)
	} else {
		c.snapshotProtected[appID] = next
	}
	for oldDir := range prev {
		if _, still := next[oldDir]; still {
			continue
		}
		if c.refs[oldDir] == 0 && !c.isSnapshotProtectedLocked(oldDir) {
			if c.pins[oldDir] > 0 {
				c.pendingDelete[oldDir] = struct{}{}
			} else {
				toRemove = append(toRemove, oldDir)
			}
		}
	}
	c.mu.Unlock()

	for _, dir := range toRemove {
		c.evictKnownVersionByDir(dir)
		_ = removeReadOnlyPath(dir)
	}
}

func (c *skillCache) isSnapshotProtectedLocked(dir string) bool {
	for _, set := range c.snapshotProtected {
		if _, ok := set[dir]; ok {
			return true
		}
	}
	return false
}

type preparedSkills struct {
	registry  runtime.SkillRegistry
	viewDir   string
	cacheDirs []string
	refs      []skillRef
}

func (r *AppRegistry) prepareAppSkills(
	ctx context.Context,
	appID string,
	gen uint64,
	sources []skillSourceSpec,
	requiredNames map[string]struct{},
	opts buildOptions,
) (preparedSkills, error) {
	publicNames := make(map[string]struct{})
	if r.deps.PublicSkills != nil {
		metas, err := r.deps.PublicSkills.List(ctx)
		if err != nil {
			return preparedSkills{}, fmt.Errorf("%w: list public skills: %v", ErrConfigValidation, err)
		}
		for _, m := range metas {
			publicNames[m.Name] = struct{}{}
		}
	}

	// 冷启动快照回退：优先按 skill_manifest 固定版本定位本地只读缓存，缺失时兜底同步拉取一次。
	var pins []func()
	releasePins := func() {
		for _, fn := range pins {
			if fn != nil {
				fn()
			}
		}
	}
	defer releasePins()

	if len(opts.pinnedSkills) > 0 {
		refs := make([]skillRef, 0, len(opts.pinnedSkills))
		for _, pinned := range opts.pinnedSkills {
			if _, dupPublic := publicNames[pinned.Name]; dupPublic {
				return preparedSkills{}, fmt.Errorf("%w: duplicate skill %q conflicts with public skill", ErrConfigValidation, pinned.Name)
			}
			cacheDir, unpin, err := r.skillCache.ensureCachedPinned(ctx, pinned.Namespace, pinned.Group, pinned.Name, pinned.VersionHash)
			if err != nil {
				return preparedSkills{}, fmt.Errorf("%w: restore pinned skill %q: %v", ErrConfigValidation, pinned.Name, err)
			}
			pins = append(pins, unpin)
			ref := pinned
			ref.CacheDir = cacheDir
			refs = append(refs, ref)
		}
		return r.finalizePreparedSkills(appID, gen, refs)
	}

	if len(requiredNames) == 0 {
		return preparedSkills{registry: r.deps.PublicSkills}, nil
	}

	sortedNames := make([]string, 0, len(requiredNames))
	for name := range requiredNames {
		sortedNames = append(sortedNames, name)
	}
	slices.Sort(sortedNames)

	explicitInSource := make(map[string]struct{})
	for _, ss := range sources {
		for _, name := range ss.Skills {
			if trimmed := strings.TrimSpace(name); trimmed != "" {
				explicitInSource[trimmed] = struct{}{}
			}
		}
	}

	var refs []skillRef
	for _, skillName := range sortedNames {
		_, isPublic := publicNames[skillName]
		_, isExplicitPrivate := explicitInSource[skillName]
		if isPublic && !isExplicitPrivate {
			// 若业务未在 skillSources 显式声明且属于公共 Skill，仍需检查是否与 Nacos 私有源重名。
			if len(sources) > 0 && r.deps.SkillClient != nil {
				for _, ss := range sources {
					ns := r.resolveNamespace(ss.Namespace)
					group := strings.TrimSpace(ss.Group)
					if ver, err := r.deps.SkillClient.ResolveVersion(ctx, ns, group, skillName); err == nil && ver != "" {
						return preparedSkills{}, fmt.Errorf("%w: duplicate skill %q exists in both public and private nacos source", ErrConfigValidation, skillName)
					}
				}
			}
			continue
		}

		if len(sources) == 0 {
			if isPublic {
				return preparedSkills{}, fmt.Errorf("%w: duplicate skill %q", ErrConfigValidation, skillName)
			}
			return preparedSkills{}, fmt.Errorf("%w: unknown skill %q (no skillSources configured)", ErrConfigValidation, skillName)
		}

		ref, unpin, err := r.resolveAndFetchSkill(ctx, skillName, sources, opts)
		if err != nil {
			return preparedSkills{}, err
		}
		pins = append(pins, unpin)
		if isPublic {
			return preparedSkills{}, fmt.Errorf("%w: duplicate skill %q conflicts with public skill", ErrConfigValidation, skillName)
		}
		refs = append(refs, ref)
	}

	return r.finalizePreparedSkills(appID, gen, refs)
}

func (r *AppRegistry) resolveAndFetchSkill(ctx context.Context, skillName string, sources []skillSourceSpec, opts buildOptions) (skillRef, func(), error) {
	var matched []skillRef
	var matchPins []func()
	releaseAll := func() {
		for _, fn := range matchPins {
			if fn != nil {
				fn()
			}
		}
	}
	var lastErr error

	for _, ss := range sources {
		if len(ss.Skills) > 0 && !slices.Contains(ss.Skills, skillName) {
			continue
		}
		ns := r.resolveNamespace(ss.Namespace)
		group := strings.TrimSpace(ss.Group)

		// 非强制刷新时，优先命中本地已有已知版本缓存并即时 pin，防止 TOCTOU 删除。
		if !opts.forceSkillRefresh {
			if ver, ok := r.skillCache.knownVersion(ns, group, skillName); ok {
				dir := r.skillCache.skillDirPath(ns, group, skillName, ver)
				if r.skillCache.tryPinExisting(dir, ns, group, skillName, ver) {
					matched = append(matched, skillRef{
						Namespace:   ns,
						Group:       group,
						Name:        skillName,
						VersionHash: ver,
						CacheDir:    dir,
					})
					d := dir
					matchPins = append(matchPins, func() { r.skillCache.unpinDir(d) })
					continue
				}
			}
		}

		if !opts.allowSkillFetch || r.deps.SkillClient == nil {
			lastErr = fmt.Errorf("skill client unavailable for %s/%s/%s", ns, group, skillName)
			continue
		}

		ver, err := r.deps.SkillClient.ResolveVersion(ctx, ns, group, skillName)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			lastErr = err
			continue
		}
		if strings.TrimSpace(ver) == "" {
			lastErr = fmt.Errorf("empty version returned for skill %q", skillName)
			continue
		}
		cacheDir, unpin, err := r.skillCache.ensureCachedPinned(ctx, ns, group, skillName, ver)
		if err != nil {
			releaseAll()
			return skillRef{}, nil, fmt.Errorf("%w: download skill %q: %v", ErrConfigValidation, skillName, err)
		}
		matched = append(matched, skillRef{
			Namespace:   ns,
			Group:       group,
			Name:        skillName,
			VersionHash: ver,
			CacheDir:    cacheDir,
		})
		matchPins = append(matchPins, unpin)
	}

	if len(matched) == 0 {
		releaseAll()
		if lastErr != nil {
			return skillRef{}, nil, fmt.Errorf("%w: resolve skill %q: %v", ErrConfigValidation, skillName, lastErr)
		}
		return skillRef{}, nil, fmt.Errorf("%w: skill %q not found in configured skillSources", ErrConfigValidation, skillName)
	}
	if len(matched) > 1 {
		releaseAll()
		return skillRef{}, nil, fmt.Errorf("%w: duplicate skill %q across multiple skillSources", ErrConfigValidation, skillName)
	}
	return matched[0], matchPins[0], nil
}

func (r *AppRegistry) finalizePreparedSkills(appID string, gen uint64, refs []skillRef) (preparedSkills, error) {
	if len(refs) == 0 {
		return preparedSkills{registry: r.deps.PublicSkills}, nil
	}
	viewDir, cacheDirs, err := r.skillCache.buildAppView(appID, gen, refs)
	if err != nil {
		return preparedSkills{}, err
	}
	privateReg := runtime.NewSkillRegistryFromFS(os.DirFS(viewDir), ".")
	combined := privateReg
	if r.deps.PublicSkills != nil {
		combined = runtime.NewCompositeSkillRegistry(r.deps.PublicSkills, privateReg)
	}
	// 立即验证索引解析与公私重名，避免延迟到 Runtime 装配阶段泄漏视图目录。
	if _, err := combined.List(context.Background()); err != nil {
		_ = removeReadOnlyPath(viewDir)
		r.skillCache.releaseCacheDirs(cacheDirs)
		return preparedSkills{}, fmt.Errorf("%w: index skills: %v", ErrConfigValidation, err)
	}
	return preparedSkills{
		registry:  combined,
		viewDir:   viewDir,
		cacheDirs: cacheDirs,
		refs:      refs,
	}, nil
}

func encodeCacheSegment(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	shortHash := hex.EncodeToString(sum[:6])

	var b strings.Builder
	for _, ch := range raw {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteRune(ch)
			if b.Len() >= 32 {
				break
			}
		}
	}
	prefix := b.String()
	if prefix == "" {
		return "s_" + shortHash
	}
	return prefix + "_" + shortHash
}

func validSkillDirName(name string) bool {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") || !utf8.ValidString(name) {
		return false
	}
	for _, ch := range name {
		if unicode.IsControl(ch) || unicode.IsSpace(ch) {
			return false
		}
	}
	return true
}

func validateExtractedDirNoEscape(root string) error {
	cleanRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	return filepath.WalkDir(cleanRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q is not allowed in skill package", ErrConfigValidation, p)
		}
		return nil
	})
}

func linkOrCopyTreeReadOnly(srcRoot, dstRoot string) error {
	return filepath.WalkDir(srcRoot, func(srcPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcRoot, srcPath)
		if err != nil {
			return err
		}
		dstPath := dstRoot
		if rel != "." {
			dstPath = filepath.Join(dstRoot, rel)
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink not allowed in skill cache %q", ErrConfigValidation, srcPath)
		}
		if d.IsDir() {
			return os.MkdirAll(dstPath, 0o755)
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return err
		}
		if err := os.Link(srcPath, dstPath); err == nil {
			return nil
		}
		// 跨设备或文件系统不支持硬链接时自动回退只读拷贝。
		return copyFileReadOnly(srcPath, dstPath)
	})
}

func copyFileReadOnly(srcPath, dstPath string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Chmod(dstPath, 0o444)
}

func makeTreeReadOnly(root string, lockRoot bool) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if p != root || lockRoot {
				dirs = append(dirs, p)
			}
			return nil
		}
		return os.Chmod(p, 0o444)
	})
	if err != nil {
		return err
	}
	// 自底向上锁定目录为只读（0555），确保子项 chmod 全部完成后再锁定父目录。
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i], 0o555); err != nil {
			return err
		}
	}
	return nil
}

func removeReadOnlyPath(root string) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	// 递归恢复写权限后再删除，避免 0555 只读目录在 macOS/Linux 上触发 EACCES。
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, _ error) error {
		if d == nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
	return os.RemoveAll(root)
}
