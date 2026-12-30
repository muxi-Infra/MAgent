package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	posixpath "path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const (
	defaultLocalTimeout     = 30 * time.Second
	defaultLocalSandboxPATH = "/usr/local/bin:/usr/bin:/bin"
	virtualWorkspaceRoot    = "/workspace"
	virtualSkillsRoot       = "/skills"
	maxLocalReadBytes       = 16 << 20 // 16 MiB 单次读取上限
	maxLocalWriteBytes      = 16 << 20 // 16 MiB 单次写入上限
	maxLocalExecOutputBytes = 1 << 20  // 1 MiB 单流输出上限
	execOutputTruncSuffix   = "\n...[output truncated]"
	execWaitDelay           = 2 * time.Second
)

var (
	errLocalWorkspaceClosed = errors.New("sandbox: local workspace is closed")

	_ runtime.WorkspaceProvider = (*LocalWorkspaceProvider)(nil)
	_ runtime.Workspace         = (*localWorkspace)(nil)
	_ runtime.WorkspaceCleaner  = (*localWorkspace)(nil)
)

// LocalWorkspaceProvider 基于宿主本地临时目录实现开发与测试用隔离工作区提供者。
// 每次 Open 独立创建运行目录并拷贝隔离挂载目录，不共享宿主环境变量，仅用于本地开发与测试。
type LocalWorkspaceProvider struct {
	rootDir string
	timeout time.Duration
}

// NewLocalWorkspaceProvider 构造本地隔离工作区提供者（未配置 RootDir 时默认使用系统临时目录下的 magent-sandbox）。
func NewLocalWorkspaceProvider(cfg config.LocalSandboxConfig) (*LocalWorkspaceProvider, error) {
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("sandbox: local timeout must be non-negative")
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = defaultLocalTimeout
	}

	rootDir := cfg.RootDir
	if rootDir == "" {
		rootDir = filepath.Join(os.TempDir(), "magent-sandbox")
	} else {
		if strings.TrimSpace(rootDir) == "" || strings.ContainsRune(rootDir, 0) {
			return nil, fmt.Errorf("sandbox: invalid local rootDir")
		}
		abs, err := filepath.Abs(filepath.Clean(rootDir))
		if err != nil {
			return nil, fmt.Errorf("sandbox: resolve local rootDir: %w", err)
		}
		rootDir = abs
	}
	if info, err := os.Stat(rootDir); err == nil && !info.IsDir() {
		return nil, fmt.Errorf("sandbox: local rootDir is not a directory")
	}

	return &LocalWorkspaceProvider{
		rootDir: rootDir,
		timeout: timeout,
	}, nil
}

// RootDir 返回解析后的本地沙箱隔离根目录。
func (p *LocalWorkspaceProvider) RootDir() string {
	return p.rootDir
}

// SkillSandboxDir 返回本地沙箱内只读 Skill 挂载目录（固定为 /skills）。
func (p *LocalWorkspaceProvider) SkillSandboxDir() string {
	return virtualSkillsRoot
}

// pathMapping 描述沙箱内虚拟目录到宿主隔离目录的映射关系。
type pathMapping struct {
	virtualPath string
	hostDir     string
	readOnly    bool
}

// localWorkspace 实现单个会话运行周期的本地隔离目录工作区。
type localWorkspace struct {
	runDir         string
	workspaceDir   string
	tmpDir         string
	skillsDir      string
	defaultTimeout time.Duration
	// mappings 按 virtualPath 长度降序排列，保证嵌套挂载（如 /workspace/.skills）优先于 /workspace 命中。
	mappings []pathMapping

	wsCtx    context.Context
	wsCancel context.CancelFunc

	mu       sync.RWMutex
	closed   bool
	inFlight sync.WaitGroup
}

// Open 创建本次运行的独立临时目录，并将声明的宿主机挂载目录隔离拷贝进运行目录。
func (p *LocalWorkspaceProvider) Open(ctx context.Context, req runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(p.rootDir, 0o700); err != nil {
		return nil, fmt.Errorf("sandbox: create local rootDir: %w", err)
	}
	rawRunDir, err := os.MkdirTemp(p.rootDir, "run-*")
	if err != nil {
		return nil, fmt.Errorf("sandbox: create run directory: %w", err)
	}
	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			_ = removeAllForce(rawRunDir)
		}
	}()

	// 规范化真实路径，避免 macOS /var -> /private/var 软链导致后续 EvalSymlinks 边界校验误报。
	runDir, err := filepath.EvalSymlinks(rawRunDir)
	if err != nil {
		return nil, fmt.Errorf("sandbox: resolve run directory: %w", err)
	}
	workspaceDir := filepath.Join(runDir, "workspace")
	tmpDir := filepath.Join(runDir, "tmp")
	if err := os.MkdirAll(workspaceDir, 0o700); err != nil {
		return nil, fmt.Errorf("sandbox: create workspace directory: %w", err)
	}
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, fmt.Errorf("sandbox: create tmp directory: %w", err)
	}

	mappings := []pathMapping{
		{virtualPath: virtualWorkspaceRoot, hostDir: workspaceDir, readOnly: false},
	}
	var mountPaths []string
	var skillsDir string

	for idx, m := range req.Mounts {
		if strings.TrimSpace(m.HostPath) == "" && strings.TrimSpace(m.MountPath) == "" {
			continue
		}
		if strings.TrimSpace(m.HostPath) == "" || strings.TrimSpace(m.MountPath) == "" {
			return nil, fmt.Errorf("sandbox: mount[%d] requires both hostPath and mountPath", idx)
		}
		vpath, err := normalizeMountPath(m.MountPath)
		if err != nil {
			return nil, fmt.Errorf("sandbox: mount[%d] invalid mountPath: %w", idx, err)
		}
		for _, prev := range mountPaths {
			if pathsOverlap(prev, vpath) {
				return nil, fmt.Errorf("sandbox: mount[%d] overlaps existing mount %q", idx, prev)
			}
		}

		hostInfo, err := os.Stat(m.HostPath)
		if err != nil {
			return nil, fmt.Errorf("sandbox: mount[%d] hostPath unavailable: %w", idx, err)
		}
		if !hostInfo.IsDir() {
			return nil, fmt.Errorf("sandbox: mount[%d] hostPath must be a directory", idx)
		}
		realHostRoot, err := filepath.EvalSymlinks(m.HostPath)
		if err != nil {
			return nil, fmt.Errorf("sandbox: mount[%d] resolve hostPath: %w", idx, err)
		}

		dstDir := filepath.Join(runDir, "mounts", fmt.Sprintf("m%d", idx))
		if err := copyDirIsolated(realHostRoot, dstDir, m.ReadOnly); err != nil {
			return nil, fmt.Errorf("sandbox: mount[%d] copy failed: %w", idx, err)
		}
		mountPaths = append(mountPaths, vpath)
		mappings = append(mappings, pathMapping{
			virtualPath: vpath,
			hostDir:     dstDir,
			readOnly:    m.ReadOnly,
		})
		if vpath == virtualSkillsRoot {
			skillsDir = dstDir
		}
	}

	slices.SortFunc(mappings, func(a, b pathMapping) int {
		if len(a.virtualPath) != len(b.virtualPath) {
			return len(b.virtualPath) - len(a.virtualPath)
		}
		return strings.Compare(a.virtualPath, b.virtualPath)
	})

	wsCtx, wsCancel := context.WithCancel(context.Background())
	cleanupOnErr = false
	return &localWorkspace{
		runDir:         runDir,
		workspaceDir:   workspaceDir,
		tmpDir:         tmpDir,
		skillsDir:      skillsDir,
		defaultTimeout: p.timeout,
		mappings:       mappings,
		wsCtx:          wsCtx,
		wsCancel:       wsCancel,
	}, nil
}

// ReadFile 从 /workspace 或已注册挂载目录中读取文件内容，拦截路径穿越、软链逃逸与超大文件。
func (w *localWorkspace) ReadFile(ctx context.Context, rawPath string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil, errLocalWorkspaceClosed
	}

	vpath, err := normalizeVirtualPath(rawPath)
	if err != nil {
		return nil, err
	}
	mapping, rel, ok := w.matchMapping(vpath)
	if !ok {
		return nil, fmt.Errorf("sandbox: path %q is outside workspace and mounts", rawPath)
	}
	if rel == "" {
		return nil, fmt.Errorf("sandbox: cannot read directory %q", rawPath)
	}

	candidate := filepath.Join(mapping.hostDir, filepath.FromSlash(rel))
	resolved, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return nil, fmt.Errorf("sandbox: read %q: %w", rawPath, err)
	}
	if !isWithinRoot(mapping.hostDir, resolved) {
		return nil, fmt.Errorf("sandbox: path %q escapes allowed root via symlink", rawPath)
	}

	// 以 O_NONBLOCK 打开避免命中命名管道（FIFO）时永久阻塞并锁死读锁，再经 f.Stat 严格校验常规文件。
	f, err := os.OpenFile(resolved, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("sandbox: open %q: %w", rawPath, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("sandbox: stat %q: %w", rawPath, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("sandbox: cannot read directory %q", rawPath)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("sandbox: cannot read non-regular file %q", rawPath)
	}
	if info.Size() > maxLocalReadBytes {
		return nil, fmt.Errorf("sandbox: file %q exceeds max read size (%d bytes)", rawPath, maxLocalReadBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxLocalReadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("sandbox: read %q: %w", rawPath, err)
	}
	if int64(len(data)) > maxLocalReadBytes {
		return nil, fmt.Errorf("sandbox: file %q exceeds max read size (%d bytes)", rawPath, maxLocalReadBytes)
	}
	return data, nil
}

// WriteFile 仅允许向 /workspace 内部写入文件，逐级校验软链边界后以临时文件重命名方式落盘。
func (w *localWorkspace) WriteFile(ctx context.Context, rawPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if int64(len(data)) > maxLocalWriteBytes {
		return fmt.Errorf("sandbox: write size %d exceeds max write size (%d bytes)", len(data), maxLocalWriteBytes)
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return errLocalWorkspaceClosed
	}

	vpath, err := normalizeVirtualPath(rawPath)
	if err != nil {
		return err
	}
	mapping, rel, ok := w.matchMapping(vpath)
	if !ok {
		return fmt.Errorf("sandbox: write path %q is outside /workspace", rawPath)
	}
	if mapping.readOnly || mapping.virtualPath != virtualWorkspaceRoot {
		return fmt.Errorf("sandbox: write path %q is outside /workspace", rawPath)
	}
	if rel == "" {
		return fmt.Errorf("sandbox: cannot write to directory %q", rawPath)
	}

	if err := verifyWriteComponents(mapping.hostDir, rel); err != nil {
		return fmt.Errorf("sandbox: write %q: %w", rawPath, err)
	}

	targetPath := filepath.Join(mapping.hostDir, filepath.FromSlash(rel))
	parentDir := filepath.Dir(targetPath)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return fmt.Errorf("sandbox: create parent dir for %q: %w", rawPath, err)
	}
	resolvedParent, err := filepath.EvalSymlinks(parentDir)
	if err != nil {
		return fmt.Errorf("sandbox: resolve parent dir for %q: %w", rawPath, err)
	}
	if !isWithinRoot(mapping.hostDir, resolvedParent) {
		return fmt.Errorf("sandbox: path %q escapes workspace root via symlink", rawPath)
	}

	// 在已校验的真实父目录下先写临时文件再原子替换，避免写入期间经软链穿透到工作区外。
	tmpFile, err := os.CreateTemp(resolvedParent, ".magent-write-*")
	if err != nil {
		return fmt.Errorf("sandbox: create temp file for %q: %w", rawPath, err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sandbox: write %q: %w", rawPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("sandbox: close temp file for %q: %w", rawPath, err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return fmt.Errorf("sandbox: chmod %q: %w", rawPath, err)
	}
	finalPath := filepath.Join(resolvedParent, filepath.Base(targetPath))
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("sandbox: rename %q: %w", rawPath, err)
	}
	cleanupTmp = false
	return nil
}

// Exec 在隔离的 /workspace 目录中执行 shell 命令，隔离进程组与环境变量并对输出做内存上限裁剪。
func (w *localWorkspace) Exec(ctx context.Context, req runtime.ExecRequest) (runtime.ExecResult, error) {
	if err := ctx.Err(); err != nil {
		return runtime.ExecResult{}, err
	}

	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return runtime.ExecResult{}, errLocalWorkspaceClosed
	}
	w.inFlight.Add(1)
	w.mu.RUnlock()
	defer w.inFlight.Done()

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = w.defaultTimeout
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stopWatch := context.AfterFunc(w.wsCtx, cancel)
	defer stopWatch()

	if err := execCtx.Err(); err != nil {
		if w.wsCtx.Err() != nil {
			return runtime.ExecResult{}, errLocalWorkspaceClosed
		}
		return runtime.ExecResult{}, err
	}

	mappedCmd := rewriteVirtualPaths(req.Command, w.mappings)
	cmd := exec.CommandContext(execCtx, "/bin/sh", "-c", mappedCmd)
	cmd.Dir = w.workspaceDir
	cmd.Env = w.execEnv()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		// 杀死整个进程组（-pgid），避免后台子进程遗留或占住 stdout/stderr 管道导致测试或服务挂死。
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	cmd.WaitDelay = execWaitDelay

	stdout := newCappedBuffer(maxLocalExecOutputBytes)
	stderr := newCappedBuffer(maxLocalExecOutputBytes)
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	err := cmd.Run()
	res := runtime.ExecResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}

	if w.wsCtx.Err() != nil {
		return res, errLocalWorkspaceClosed
	}
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	if execCtx.Err() != nil {
		return res, fmt.Errorf("sandbox: command timed out after %s: %w", timeout, execCtx.Err())
	}
	if err == nil {
		return res, nil
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
		return res, nil
	}
	return res, err
}

// Clean 清空 /workspace 内全部文件并保留空目录与只读挂载，在等待在途 Exec 结束后再执行清场。
func (w *localWorkspace) Clean(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errLocalWorkspaceClosed
	}
	if err := w.waitInFlight(ctx); err != nil {
		return err
	}

	_ = os.Chmod(w.workspaceDir, 0o700)
	entries, err := os.ReadDir(w.workspaceDir)
	if err != nil {
		if os.IsNotExist(err) {
			return os.MkdirAll(w.workspaceDir, 0o700)
		}
		return fmt.Errorf("sandbox: read workspace dir for clean: %w", err)
	}
	for _, entry := range entries {
		if err := removeAllForce(filepath.Join(w.workspaceDir, entry.Name())); err != nil {
			return fmt.Errorf("sandbox: clean workspace entry %q: %w", entry.Name(), err)
		}
	}
	return nil
}

// Close 幂等关闭工作区：立即取消在途命令、等待退出并删除整棵运行临时目录。
func (w *localWorkspace) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.wsCancel()
	w.mu.Unlock()

	w.inFlight.Wait()
	return removeAllForce(w.runDir)
}

func (w *localWorkspace) waitInFlight(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		w.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *localWorkspace) execEnv() []string {
	env := []string{
		"PATH=" + defaultLocalSandboxPATH,
		"HOME=" + w.workspaceDir,
		"TMPDIR=" + w.tmpDir,
		"LANG=C.UTF-8",
		"WORKSPACE_DIR=" + w.workspaceDir,
	}
	if w.skillsDir != "" {
		env = append(env, "SKILLS_DIR="+w.skillsDir)
	}
	return env
}

func (w *localWorkspace) matchMapping(vpath string) (pathMapping, string, bool) {
	for _, m := range w.mappings {
		if vpath == m.virtualPath {
			return m, "", true
		}
		if strings.HasPrefix(vpath, m.virtualPath+"/") {
			return m, strings.TrimPrefix(vpath, m.virtualPath+"/"), true
		}
	}
	return pathMapping{}, "", false
}

// normalizeMountPath 规范化并校验挂载点路径，禁止空段穿越、根路径及覆盖 /workspace 本身。
func normalizeMountPath(raw string) (string, error) {
	if raw == "" || raw != strings.TrimSpace(raw) || strings.ContainsRune(raw, 0) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", fmt.Errorf("must be a clean absolute path")
	}
	if !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("must start with /")
	}
	if hasParentTraversal(raw) {
		return "", fmt.Errorf("must not contain '..'")
	}
	cleaned := posixpath.Clean(raw)
	if cleaned == "/" || cleaned == virtualWorkspaceRoot || strings.HasPrefix(cleaned, virtualWorkspaceRoot+"/") {
		return "", fmt.Errorf("cannot mount at %q", cleaned)
	}
	return cleaned, nil
}

// normalizeVirtualPath 将相对路径映射到 /workspace 下，并在 Clean 前拦截显式 ".." 穿越。
func normalizeVirtualPath(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("sandbox: invalid path")
	}
	candidate := raw
	if !strings.HasPrefix(candidate, "/") {
		candidate = virtualWorkspaceRoot + "/" + candidate
	}
	if hasParentTraversal(candidate) {
		return "", fmt.Errorf("sandbox: path %q must not contain '..'", raw)
	}
	return posixpath.Clean(candidate), nil
}

func hasParentTraversal(p string) bool {
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func isWithinRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return !filepath.IsAbs(rel)
}

// verifyWriteComponents 逐级检查已存在的路径组件，阻断父目录或目标文件经软链逃逸出工作区根目录。
func verifyWriteComponents(root, rel string) error {
	parts := strings.Split(rel, "/")
	cur := root
	for i, part := range parts {
		if part == "" || part == "." {
			continue
		}
		next := filepath.Join(cur, part)
		info, err := os.Lstat(next)
		if err != nil {
			if os.IsNotExist(err) {
				// 剩余父目录尚未创建，只需确保当前已存在前缀未逃逸。
				resolvedCur, resolveErr := filepath.EvalSymlinks(cur)
				if resolveErr != nil || !isWithinRoot(root, resolvedCur) {
					return fmt.Errorf("path escapes workspace root")
				}
				return nil
			}
			return err
		}
		isLast := i == len(parts)-1
		if info.Mode()&os.ModeSymlink != 0 {
			// 悬空软链或指向工作区外的软链一律拒绝，防止写入穿透到宿主路径。
			resolved, resolveErr := filepath.EvalSymlinks(next)
			if resolveErr != nil || !isWithinRoot(root, resolved) {
				return fmt.Errorf("symlink escapes workspace root")
			}
			if isLast {
				targetInfo, statErr := os.Stat(resolved)
				if statErr == nil && targetInfo.IsDir() {
					return fmt.Errorf("target path is a directory")
				}
			}
		} else if isLast && info.IsDir() {
			return fmt.Errorf("target path is a directory")
		}
		cur = next
	}
	return nil
}

// copyDirIsolated 将宿主目录内容复制到隔离目录，跳过逃逸出宿主根目录的软链，并在只读模式下收敛权限。
func copyDirIsolated(realHostRoot, dstRoot string, readOnly bool) error {
	if err := os.MkdirAll(dstRoot, 0o700); err != nil {
		return err
	}
	var createdDirs []string
	createdDirs = append(createdDirs, dstRoot)

	err := filepath.WalkDir(realHostRoot, func(srcPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(realHostRoot, srcPath)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		dstPath := filepath.Join(dstRoot, rel)

		mode := d.Type()
		if mode&os.ModeSymlink != 0 {
			resolved, err := filepath.EvalSymlinks(srcPath)
			if err != nil || !isWithinRoot(realHostRoot, resolved) {
				// 跳过断链与指向宿主根目录外部的软链，避免把宿主机敏感文件带入沙箱。
				return nil
			}
			targetInfo, err := os.Stat(resolved)
			if err != nil || !targetInfo.Mode().IsRegular() {
				// 跳过目录软链（防止递归成环）及非常规设备文件。
				return nil
			}
			return copyRegularFile(resolved, dstPath, targetInfo.Mode(), readOnly)
		}
		if d.IsDir() {
			if err := os.MkdirAll(dstPath, 0o700); err != nil {
				return err
			}
			createdDirs = append(createdDirs, dstPath)
			return nil
		}
		if !mode.IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return copyRegularFile(srcPath, dstPath, info.Mode(), readOnly)
	})
	if err != nil {
		return err
	}

	if readOnly {
		// 自底向上将目录收敛为只读（0o500），防止沙箱进程在只读挂载内新建、改名或删除文件。
		for i := len(createdDirs) - 1; i >= 0; i-- {
			if err := os.Chmod(createdDirs[i], 0o500); err != nil {
				return err
			}
		}
	}
	return nil
}

func copyRegularFile(srcPath, dstPath string, srcMode fs.FileMode, readOnly bool) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return err
	}
	if err := dst.Close(); err != nil {
		return err
	}

	perm := fs.FileMode(0o600)
	if readOnly {
		perm = 0o400
	}
	if srcMode&0o100 != 0 {
		perm |= 0o100
	}
	return os.Chmod(dstPath, perm)
}

// removeAllForce 先恢复只读目录与常规文件的写权限再删除，跳过软链以免修改宿主外部文件权限。
func removeAllForce(root string) error {
	if root == "" {
		return nil
	}
	if _, err := os.Lstat(root); os.IsNotExist(err) {
		return nil
	}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			_ = os.Chmod(p, 0o700)
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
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

// rewriteVirtualPaths 仅在路径 token 边界处把虚拟挂载前缀重写为本地隔离目录，
// 并根据当前单/双引号上下文转义含空白或特殊字符的宿主路径，避免断词或误伤 URL 子串。
func rewriteVirtualPaths(cmd string, mappings []pathMapping) string {
	if len(mappings) == 0 || cmd == "" {
		return cmd
	}
	const (
		quoteNone   = 0
		quoteSingle = 1
		quoteDouble = 2
	)
	var out strings.Builder
	out.Grow(len(cmd))
	quote := quoteNone
	for i := 0; i < len(cmd); {
		if i == 0 || isPathBoundaryBefore(cmd[i-1]) {
			matched := false
			for _, m := range mappings {
				if strings.HasPrefix(cmd[i:], m.virtualPath) {
					end := i + len(m.virtualPath)
					if end == len(cmd) || isPathBoundaryAfter(cmd[end]) {
						out.WriteString(formatHostDirForShell(m.hostDir, quote))
						i = end
						matched = true
						break
					}
				}
			}
			if matched {
				continue
			}
		}

		ch := cmd[i]
		switch quote {
		case quoteNone:
			if ch == '\\' && i+1 < len(cmd) {
				out.WriteByte(ch)
				out.WriteByte(cmd[i+1])
				i += 2
				continue
			}
			switch ch {
			case '\'':
				quote = quoteSingle
			case '"':
				quote = quoteDouble
			}
		case quoteSingle:
			if ch == '\'' {
				quote = quoteNone
			}
		case quoteDouble:
			if ch == '\\' && i+1 < len(cmd) {
				out.WriteByte(ch)
				out.WriteByte(cmd[i+1])
				i += 2
				continue
			}
			if ch == '"' {
				quote = quoteNone
			}
		}
		out.WriteByte(ch)
		i++
	}
	return out.String()
}

func formatHostDirForShell(hostDir string, quote int) string {
	switch quote {
	case 1: // 单引号内部仅需转义单引号本身。
		return strings.ReplaceAll(hostDir, "'", `'\''`)
	case 2: // 双引号内部转义可能被 shell 展开的元字符。
		var b strings.Builder
		b.Grow(len(hostDir))
		for i := 0; i < len(hostDir); i++ {
			switch hostDir[i] {
			case '\\', '"', '$', '`':
				b.WriteByte('\\')
			}
			b.WriteByte(hostDir[i])
		}
		return b.String()
	default:
		if isShellSafeUnquoted(hostDir) {
			return hostDir
		}
		return "'" + strings.ReplaceAll(hostDir, "'", `'\''`) + "'"
	}
}

func isShellSafeUnquoted(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '/', '.', '_', '-', '+', '@', ':':
			continue
		default:
			return false
		}
	}
	return true
}

func isPathBoundaryBefore(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\'', '"', '=', ':', '(', ';', '&', '|', '>', '<':
		return true
	default:
		return false
	}
}

func isPathBoundaryAfter(b byte) bool {
	switch b {
	case '/', ' ', '\t', '\n', '\r', '\'', '"', ';', '&', '|', ')', '>', '<':
		return true
	default:
		return false
	}
}

// cappedBuffer 限制单流捕获字节数上限，同时始终向管道返回成功写入以免子进程因 EPIPE 异常中止。
type cappedBuffer struct {
	limit     int
	buf       bytes.Buffer
	truncated bool
}

func newCappedBuffer(limit int) *cappedBuffer {
	return &cappedBuffer{limit: limit}
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	remain := b.limit - b.buf.Len()
	if remain > 0 {
		if len(p) > remain {
			b.buf.Write(p[:remain])
			b.truncated = true
		} else {
			b.buf.Write(p)
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return origLen, nil
}

func (b *cappedBuffer) String() string {
	if !b.truncated {
		return b.buf.String()
	}
	keep := b.limit - len(execOutputTruncSuffix)
	if keep < 0 {
		keep = 0
	}
	raw := b.buf.Bytes()
	if len(raw) > keep {
		raw = raw[:keep]
	}
	return string(raw) + execOutputTruncSuffix
}
