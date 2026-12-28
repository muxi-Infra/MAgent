package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestNewLocalWorkspaceProviderValidation(t *testing.T) {
	if _, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{Timeout: -1 * time.Second}); err == nil {
		t.Fatal("expected negative timeout to be rejected")
	}
	if _, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: "   "}); err == nil {
		t.Fatal("expected whitespace-only rootDir to be rejected")
	}

	regularFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: regularFile}); err == nil {
		t.Fatal("expected regular file rootDir to be rejected")
	}

	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{})
	if err != nil {
		t.Fatalf("default LocalWorkspaceProvider failed: %v", err)
	}
	if p.timeout != defaultLocalTimeout {
		t.Fatalf("default timeout = %s, want %s", p.timeout, defaultLocalTimeout)
	}
}

func TestLocalWorkspaceReadWriteCleanAndClose(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "sandbox-root")
	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: root})
	if err != nil {
		t.Fatal(err)
	}

	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-1", UserID: "u-1", SessionID: "s-1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	// 支持 /workspace 绝对虚拟路径与相对路径，并自动创建父目录。
	if err := ws.WriteFile(ctx, "/workspace/nested/a.txt", []byte("hello")); err != nil {
		t.Fatalf("WriteFile absolute failed: %v", err)
	}
	if err := ws.WriteFile(ctx, "rel/b.txt", []byte("world")); err != nil {
		t.Fatalf("WriteFile relative failed: %v", err)
	}

	gotA, err := ws.ReadFile(ctx, "/workspace/nested/a.txt")
	if err != nil || string(gotA) != "hello" {
		t.Fatalf("ReadFile absolute = (%q, %v)", gotA, err)
	}
	gotB, err := ws.ReadFile(ctx, "rel/b.txt")
	if err != nil || string(gotB) != "world" {
		t.Fatalf("ReadFile relative = (%q, %v)", gotB, err)
	}

	// Clean 应清空 /workspace 内容但保持工作区可继续写入。
	cleaner, ok := ws.(runtime.WorkspaceCleaner)
	if !ok {
		t.Fatal("expected local workspace to implement WorkspaceCleaner")
	}
	if err := cleaner.Clean(ctx); err != nil {
		t.Fatalf("Clean failed: %v", err)
	}
	if _, err := ws.ReadFile(ctx, "/workspace/nested/a.txt"); err == nil {
		t.Fatal("expected file to be removed after Clean")
	}
	if err := ws.WriteFile(ctx, "/workspace/after-clean.txt", []byte("ok")); err != nil {
		t.Fatalf("WriteFile after Clean failed: %v", err)
	}

	// Close 必须幂等删除整棵 runDir，且关闭后所有操作报错。
	lw := ws.(*localWorkspace)
	runDir := lw.runDir
	if err := ws.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := ws.Close(); err != nil {
		t.Fatalf("second Close should be idempotent, got: %v", err)
	}
	if _, err := os.Stat(runDir); !os.IsNotExist(err) {
		t.Fatalf("expected runDir %s to be deleted after Close, err=%v", runDir, err)
	}
	if _, err := ws.ReadFile(ctx, "/workspace/after-clean.txt"); err == nil {
		t.Fatal("expected ReadFile after Close to fail")
	}
	if err := ws.WriteFile(ctx, "/workspace/x.txt", []byte("1")); err == nil {
		t.Fatal("expected WriteFile after Close to fail")
	}
	if _, err := ws.Exec(ctx, runtime.ExecRequest{Command: "echo hi"}); err == nil {
		t.Fatal("expected Exec after Close to fail")
	}
	if err := cleaner.Clean(ctx); err == nil {
		t.Fatal("expected Clean after Close to fail")
	}
}

func TestLocalWorkspacePathTraversalAndSymlinkEscapeBlocked(t *testing.T) {
	ctx := context.Background()
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	// 1) ".." 路径穿越与越界路径必须被拦截。
	for _, bad := range []string{
		"../secret.txt",
		"/workspace/../secret.txt",
		"/workspace/a/../../etc/passwd",
		"/etc/passwd",
		"/workspace",
	} {
		if _, err := ws.ReadFile(ctx, bad); err == nil {
			t.Errorf("ReadFile(%q) should fail", bad)
		}
		if err := ws.WriteFile(ctx, bad, []byte("x")); err == nil {
			t.Errorf("WriteFile(%q) should fail", bad)
		}
	}

	// 2) 通过 bash 在工作区内制造指向宿主外部的软链（文件、目录、悬空软链），读写均须拦截。
	lw := ws.(*localWorkspace)
	if err := os.Symlink(outsideFile, filepath.Join(lw.workspaceDir, "escape-file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(lw.workspaceDir, "escape-dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outsideDir, "new-outside.txt"), filepath.Join(lw.workspaceDir, "dangling-escape")); err != nil {
		t.Fatal(err)
	}

	if _, err := ws.ReadFile(ctx, "/workspace/escape-file"); err == nil {
		t.Fatal("ReadFile followed escaping file symlink")
	}
	if _, err := ws.ReadFile(ctx, "/workspace/escape-dir/secret.txt"); err == nil {
		t.Fatal("ReadFile followed escaping dir symlink")
	}
	if err := ws.WriteFile(ctx, "/workspace/escape-file", []byte("pwn")); err == nil {
		t.Fatal("WriteFile followed escaping file symlink")
	}
	if err := ws.WriteFile(ctx, "/workspace/escape-dir/pwn.txt", []byte("pwn")); err == nil {
		t.Fatal("WriteFile followed escaping dir symlink")
	}
	if err := ws.WriteFile(ctx, "/workspace/dangling-escape", []byte("pwn")); err == nil {
		t.Fatal("WriteFile followed dangling escaping symlink")
	}

	// 确认宿主机外部文件未被篡改，且未创建新文件。
	gotOutside, err := os.ReadFile(outsideFile)
	if err != nil || string(gotOutside) != "top-secret" {
		t.Fatalf("outside file mutated: (%q, %v)", gotOutside, err)
	}
	if _, err := os.Stat(filepath.Join(outsideDir, "pwn.txt")); !os.IsNotExist(err) {
		t.Fatal("outside dir received written file via symlink")
	}
	if _, err := os.Stat(filepath.Join(outsideDir, "new-outside.txt")); !os.IsNotExist(err) {
		t.Fatal("outside dir received written file via dangling symlink")
	}

	// 3) 超过写上限的写入应被拒绝。
	oversized := make([]byte, maxLocalWriteBytes+1)
	if err := ws.WriteFile(ctx, "/workspace/huge.bin", oversized); err == nil {
		t.Fatal("expected oversized WriteFile to fail")
	}
}

func TestLocalWorkspaceMountsIsolationReadOnlyAndCleanPreservation(t *testing.T) {
	ctx := context.Background()
	outsideFile := filepath.Join(t.TempDir(), "host-secret.txt")
	if err := os.WriteFile(outsideFile, []byte("host-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	skillsHost := t.TempDir()
	if err := os.MkdirAll(filepath.Join(skillsHost, "demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillsHost, "demo", "SKILL.md"), []byte("# Demo Skill"), 0o644); err != nil {
		t.Fatal(err)
	}
	// 在宿主挂载目录中放入逃逸软链，Open 拷贝时必须跳过以免泄密。
	if err := os.Symlink(outsideFile, filepath.Join(skillsHost, "escape.txt")); err != nil {
		t.Fatal(err)
	}

	nestedHost := t.TempDir()
	if err := os.WriteFile(filepath.Join(nestedHost, "guide.txt"), []byte("nested-guide"), 0o644); err != nil {
		t.Fatal(err)
	}

	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	// 不存在的 HostPath 必须明确报错。
	if _, err := p.Open(ctx, runtime.WorkspaceOpenRequest{
		Mounts: []runtime.WorkspaceMount{{HostPath: filepath.Join(t.TempDir(), "missing"), MountPath: "/skills", ReadOnly: true}},
	}); err == nil {
		t.Fatal("expected missing HostPath to fail Open")
	}

	// 非法或重叠 MountPath 必须报错（包括嵌套在 /workspace 下的路径，保证相对/绝对路径语义一致）。
	for _, badMounts := range [][]runtime.WorkspaceMount{
		{{HostPath: skillsHost, MountPath: "/../skills", ReadOnly: true}},
		{{HostPath: skillsHost, MountPath: "skills", ReadOnly: true}},
		{{HostPath: skillsHost, MountPath: "/workspace", ReadOnly: true}},
		{{HostPath: nestedHost, MountPath: "/workspace/.skills", ReadOnly: true}},
		{
			{HostPath: skillsHost, MountPath: "/skills", ReadOnly: true},
			{HostPath: nestedHost, MountPath: "/skills/sub", ReadOnly: true},
		},
	} {
		if badWS, err := p.Open(ctx, runtime.WorkspaceOpenRequest{Mounts: badMounts}); err == nil {
			_ = badWS.Close()
			t.Errorf("expected invalid mounts %+v to fail Open", badMounts)
		}
	}

	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{
		Mounts: []runtime.WorkspaceMount{
			{HostPath: skillsHost, MountPath: "/skills", ReadOnly: true},
			{HostPath: nestedHost, MountPath: "/official", ReadOnly: true},
		},
	})
	if err != nil {
		t.Fatalf("Open with mounts failed: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	// 1) ReadFile 可读取挂载文件，且跳过了逃逸软链。
	got, err := ws.ReadFile(ctx, "/skills/demo/SKILL.md")
	if err != nil || string(got) != "# Demo Skill" {
		t.Fatalf("ReadFile(/skills/demo/SKILL.md) = (%q, %v)", got, err)
	}
	if _, err := ws.ReadFile(ctx, "/skills/escape.txt"); err == nil {
		t.Fatal("expected escaping symlink inside mount to be skipped")
	}
	gotOfficial, err := ws.ReadFile(ctx, "/official/guide.txt")
	if err != nil || string(gotOfficial) != "nested-guide" {
		t.Fatalf("ReadFile(/official/guide.txt) = (%q, %v)", gotOfficial, err)
	}

	// 2) WriteFile 拒绝写入只读挂载。
	if err := ws.WriteFile(ctx, "/skills/demo/SKILL.md", []byte("tampered")); err == nil {
		t.Fatal("WriteFile into /skills should fail")
	}
	if err := ws.WriteFile(ctx, "/official/guide.txt", []byte("tampered")); err == nil {
		t.Fatal("WriteFile into /official should fail")
	}

	// 3) Exec 可通过虚拟路径与 SKILLS_DIR 访问挂载，且无法修改宿主目录。
	res, err := ws.Exec(ctx, runtime.ExecRequest{Command: `cat /skills/demo/SKILL.md && echo "" && test -f "$SKILLS_DIR/demo/SKILL.md" && cat /official/guide.txt`})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("Exec reading mounts failed: res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.Stdout, "# Demo Skill") || !strings.Contains(res.Stdout, "nested-guide") {
		t.Fatalf("unexpected stdout: %q", res.Stdout)
	}

	// 尝试通过 bash 写入只读挂载并确认宿主机缓存完全未变。
	_, _ = ws.Exec(ctx, runtime.ExecRequest{Command: `echo hacked > /skills/demo/SKILL.md`})
	hostData, err := os.ReadFile(filepath.Join(skillsHost, "demo", "SKILL.md"))
	if err != nil || string(hostData) != "# Demo Skill" {
		t.Fatalf("host skill cache mutated: (%q, %v)", hostData, err)
	}

	// 4) Clean 只清空 /workspace，保留只读挂载。
	if err := ws.WriteFile(ctx, "/workspace/temp.txt", []byte("tmp")); err != nil {
		t.Fatal(err)
	}
	if err := ws.(runtime.WorkspaceCleaner).Clean(ctx); err != nil {
		t.Fatalf("Clean failed: %v", err)
	}
	if _, err := ws.ReadFile(ctx, "/workspace/temp.txt"); err == nil {
		t.Fatal("expected /workspace/temp.txt to be cleaned")
	}
	if gotAfter, err := ws.ReadFile(ctx, "/skills/demo/SKILL.md"); err != nil || string(gotAfter) != "# Demo Skill" {
		t.Fatalf("Clean should preserve /skills mount, got=(%q, %v)", gotAfter, err)
	}
	if gotOfficialAfter, err := ws.ReadFile(ctx, "/official/guide.txt"); err != nil || string(gotOfficialAfter) != "nested-guide" {
		t.Fatalf("Clean should preserve /official mount, got=(%q, %v)", gotOfficialAfter, err)
	}
}

func TestLocalWorkspaceExecEnvIsolationPathMappingTimeoutAndOutputCap(t *testing.T) {
	ctx := context.Background()
	t.Setenv("MAGENT_MASTER_KEY", "super-secret-master-key")
	t.Setenv("MAGENT_MYSQL_DSN", "root:secret@tcp(127.0.0.1:3306)/magent")

	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{
		RootDir: t.TempDir(),
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	// 1) 环境变量白名单：绝不泄露宿主敏感环境变量。
	envRes, err := ws.Exec(ctx, runtime.ExecRequest{Command: "env"})
	if err != nil || envRes.ExitCode != 0 {
		t.Fatalf("env failed: res=%+v err=%v", envRes, err)
	}
	if strings.Contains(envRes.Stdout, "super-secret-master-key") || strings.Contains(envRes.Stdout, "MAGENT_MYSQL_DSN") {
		t.Fatalf("host secrets leaked into sandbox env:\n%s", envRes.Stdout)
	}
	for _, wantKey := range []string{"PATH=", "HOME=", "TMPDIR=", "LANG=C.UTF-8", "WORKSPACE_DIR="} {
		if !strings.Contains(envRes.Stdout, wantKey) {
			t.Fatalf("expected %q in sandbox env, got:\n%s", wantKey, envRes.Stdout)
		}
	}

	// 2) 非零退出码返回 (ExecResult{ExitCode: N}, nil)，不作为 Go error 返回。
	exitRes, err := ws.Exec(ctx, runtime.ExecRequest{Command: "echo out; echo err >&2; exit 7"})
	if err != nil {
		t.Fatalf("non-zero exit should not return error, got: %v", err)
	}
	if exitRes.ExitCode != 7 || strings.TrimSpace(exitRes.Stdout) != "out" || strings.TrimSpace(exitRes.Stderr) != "err" {
		t.Fatalf("unexpected non-zero ExecResult: %+v", exitRes)
	}

	// 3) 模拟 SDK stage_offload 分片合并命令，并验证 URL 中的 /workspace 不被误改。
	if err := ws.WriteFile(ctx, "/workspace/a.part.0", []byte("part0-")); err != nil {
		t.Fatal(err)
	}
	if err := ws.WriteFile(ctx, "/workspace/a.part.1", []byte("part1")); err != nil {
		t.Fatal(err)
	}
	mergeCmd := "cat '/workspace/a.part.0' '/workspace/a.part.1' > '/workspace/a' && rm -f '/workspace/a.part.0' '/workspace/a.part.1' && printf '%s' 'https://example.com/workspace/doc'"
	mergeRes, err := ws.Exec(ctx, runtime.ExecRequest{Command: mergeCmd})
	if err != nil || mergeRes.ExitCode != 0 {
		t.Fatalf("stage_offload merge command failed: res=%+v err=%v", mergeRes, err)
	}
	if mergeRes.Stdout != "https://example.com/workspace/doc" {
		t.Fatalf("URL containing /workspace was mangled: %q", mergeRes.Stdout)
	}
	merged, err := ws.ReadFile(ctx, "/workspace/a")
	if err != nil || string(merged) != "part0-part1" {
		t.Fatalf("merged file = (%q, %v)", merged, err)
	}

	// 4) 超时必须立刻杀死整个进程组（包括后台子进程），避免等待子进程拖垮测试。
	start := time.Now()
	_, err = ws.Exec(ctx, runtime.ExecRequest{
		Command: "sleep 30 & sleep 30",
		Timeout: 150 * time.Millisecond,
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("process group kill took too long (%s); child process may have leaked", elapsed)
	}

	// 5) 输出超过 1 MiB 时自动截断，且不因 EPIPE 导致命令异常退出。
	bigCmd := "dd if=/dev/zero bs=4096 count=512 2>/dev/null | tr '\\0' 'A'"
	bigRes, err := ws.Exec(ctx, runtime.ExecRequest{Command: bigCmd})
	if err != nil || bigRes.ExitCode != 0 {
		t.Fatalf("capped output command failed: exit=%d err=%v", bigRes.ExitCode, err)
	}
	if len(bigRes.Stdout) > maxLocalExecOutputBytes || !strings.HasSuffix(bigRes.Stdout, execOutputTruncSuffix) {
		t.Fatalf("expected truncated stdout <= %d bytes, got len=%d suffix=%q",
			maxLocalExecOutputBytes, len(bigRes.Stdout), bigRes.Stdout[max(0, len(bigRes.Stdout)-32):])
	}
}

func TestLocalWorkspaceConcurrentCloseCancelsInFlightExec(t *testing.T) {
	ctx := context.Background()
	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	var execErr error
	go func() {
		defer wg.Done()
		_, execErr = ws.Exec(ctx, runtime.ExecRequest{Command: "sleep 30", Timeout: 10 * time.Second})
	}()

	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if err := ws.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	wg.Wait()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close waited too long for in-flight Exec: %s", time.Since(start))
	}
	if execErr == nil {
		t.Fatal("expected in-flight Exec to fail when workspace closed")
	}
}

func TestRewriteVirtualPathsBoundaries(t *testing.T) {
	mappings := []pathMapping{
		{virtualPath: "/workspace", hostDir: "/tmp/run/workspace"},
		{virtualPath: "/official", hostDir: "/tmp/run/mounts/m0"},
		{virtualPath: "/skills", hostDir: "/tmp/run/mounts/m1"},
	}

	cases := []struct {
		in   string
		want string
	}{
		{
			in:   "ls /skills",
			want: "ls /tmp/run/mounts/m1",
		},
		{
			in:   "cat '/workspace/a.part.0' > '/workspace/a'",
			want: "cat '/tmp/run/workspace/a.part.0' > '/tmp/run/workspace/a'",
		},
		{
			in:   "cat /official/guide.md",
			want: "cat /tmp/run/mounts/m0/guide.md",
		},
		{
			in:   "curl https://example.com/workspace/v1 && echo /workspace2",
			want: "curl https://example.com/workspace/v1 && echo /workspace2",
		},
		{
			in:   "DIR=/workspace/out; (cat</skills/a>/workspace/b)|wc -c",
			want: "DIR=/tmp/run/workspace/out; (cat</tmp/run/mounts/m1/a>/tmp/run/workspace/b)|wc -c",
		},
	}

	for _, tc := range cases {
		got := rewriteVirtualPaths(tc.in, mappings)
		if got != tc.want {
			t.Errorf("rewriteVirtualPaths(%q)\n got: %q\nwant: %q", tc.in, got, tc.want)
		}
	}

	spaced := []pathMapping{
		{virtualPath: "/workspace", hostDir: "/tmp/my sandbox/workspace"},
	}
	if got := rewriteVirtualPaths(`cat /workspace/a.txt '/workspace/b.txt' "/workspace/c.txt"`, spaced); got != `cat '/tmp/my sandbox/workspace'/a.txt '/tmp/my sandbox/workspace/b.txt' "/tmp/my sandbox/workspace/c.txt"` {
		t.Fatalf("unexpected spaced rewrite: %q", got)
	}
}

func TestCappedBufferExactBoundary(t *testing.T) {
	exact := bytes.Repeat([]byte("x"), 64)
	buf := newCappedBuffer(64)
	if n, err := buf.Write(exact); err != nil || n != 64 {
		t.Fatalf("Write exact = (%d, %v)", n, err)
	}
	if buf.String() != string(exact) {
		t.Fatal("exact-limit output should not be truncated")
	}
	if n, err := buf.Write([]byte("!")); err != nil || n != 1 {
		t.Fatalf("Write overflow = (%d, %v)", n, err)
	}
	if len(buf.String()) > 64 || !strings.HasSuffix(buf.String(), execOutputTruncSuffix) {
		t.Fatalf("overflow output not capped cleanly: %q", buf.String())
	}
}

func TestLocalWorkspaceReadFileRejectsFIFOWithoutBlocking(t *testing.T) {
	ctx := context.Background()
	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	fifoPath := filepath.Join(ws.(*localWorkspace).workspaceDir, "pipe")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo failed: %v", err)
	}

	readErrCh := make(chan error, 1)
	go func() {
		_, err := ws.ReadFile(ctx, "/workspace/pipe")
		readErrCh <- err
	}()

	select {
	case err := <-readErrCh:
		if err == nil {
			t.Fatal("expected ReadFile on FIFO to return error")
		}
	case <-time.After(1 * time.Second):
		// 解除可能卡住的阻塞 open 以便测试进程退出。
		f, _ := os.OpenFile(fifoPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if f != nil {
			_ = f.Close()
		}
		t.Fatal("ReadFile blocked on FIFO instead of rejecting immediately")
	}
}

func TestLocalWorkspaceExecWithSpacedRootDir(t *testing.T) {
	ctx := context.Background()
	spacedRoot := filepath.Join(t.TempDir(), "my sandbox root")
	skillsHost := filepath.Join(t.TempDir(), "my skills host")
	if err := os.MkdirAll(filepath.Join(skillsHost, "demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillsHost, "demo", "SKILL.md"), []byte("spaced-skill"), 0o644); err != nil {
		t.Fatal(err)
	}

	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: spacedRoot})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{
		Mounts: []runtime.WorkspaceMount{{HostPath: skillsHost, MountPath: "/skills", ReadOnly: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	if err := ws.WriteFile(ctx, "/workspace/a.txt", []byte("spaced-ws")); err != nil {
		t.Fatal(err)
	}

	// 同时验证无引号、单引号与双引号三种上下文均不会因 rootDir 含空格断词。
	cmd := `cat /workspace/a.txt && echo "" && cat '/workspace/a.txt' && echo "" && cat "/workspace/a.txt" && echo "" && cat /skills/demo/SKILL.md`
	res, err := ws.Exec(ctx, runtime.ExecRequest{Command: cmd})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("Exec with spaced rootDir failed: res=%+v err=%v", res, err)
	}
	if strings.Count(res.Stdout, "spaced-ws") != 3 || !strings.Contains(res.Stdout, "spaced-skill") {
		t.Fatalf("unexpected stdout with spaced rootDir: %q", res.Stdout)
	}
}

func TestLocalWorkspaceCleanWaitsForInFlightExec(t *testing.T) {
	ctx := context.Background()
	p, err := NewLocalWorkspaceProvider(config.LocalSandboxConfig{RootDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	startedPath := filepath.Join(ws.(*localWorkspace).workspaceDir, "started")
	execDone := make(chan runtime.ExecResult, 1)
	execErrCh := make(chan error, 1)
	go func() {
		res, err := ws.Exec(ctx, runtime.ExecRequest{
			Command: "echo running > /workspace/started && sleep 0.25 && test -f /workspace/started && echo ok > /workspace/finished",
			Timeout: 5 * time.Second,
		})
		if err != nil {
			execErrCh <- err
			return
		}
		execDone <- res
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(startedPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(startedPath); err != nil {
		t.Fatalf("exec did not create started marker in time: %v", err)
	}

	// 带超时的 Clean 应响应取消；正常 Clean 应等待在途 Exec 完成后再清场。
	cancelCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if err := ws.(runtime.WorkspaceCleaner).Clean(cancelCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Clean with short timeout to return DeadlineExceeded while Exec runs, got %v", err)
	}

	if err := ws.(runtime.WorkspaceCleaner).Clean(ctx); err != nil {
		t.Fatalf("Clean after waiting for Exec failed: %v", err)
	}

	select {
	case err := <-execErrCh:
		t.Fatalf("in-flight Exec errored during Clean: %v", err)
	case res := <-execDone:
		if res.ExitCode != 0 {
			t.Fatalf("in-flight Exec lost its workspace file during Clean: res=%+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Exec did not complete before Clean returned")
	}

	if _, err := ws.ReadFile(ctx, "/workspace/finished"); err == nil {
		t.Fatal("expected /workspace/finished to be removed by Clean")
	}
}
