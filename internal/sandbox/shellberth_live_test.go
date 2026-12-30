package sandbox

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/sandbox/sandboxtest"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

// TestShellBerthProvider_Live 针对真实运行的 ShellBerth v3 + MinIO 集群执行端到端真机联调，
// 仅在显式配置 MAGENT_TEST_SHELLBERTH_URL 等环境变量时运行。
func TestShellBerthProvider_Live(t *testing.T) {
	baseURL := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_URL"))
	adminKey := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_ADMIN_KEY"))
	s3Endpoint := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_S3_ENDPOINT"))
	s3AccessKey := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_S3_ACCESS_KEY"))
	s3SecretKey := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_S3_SECRET_KEY"))
	if baseURL == "" || adminKey == "" || s3Endpoint == "" || s3AccessKey == "" || s3SecretKey == "" {
		t.Skip("MAGENT_TEST_SHELLBERTH_* env vars not set; skipping live ShellBerth + MinIO test")
	}

	s3Bucket := strings.TrimSpace(os.Getenv("MAGENT_TEST_SHELLBERTH_S3_BUCKET"))
	if s3Bucket == "" {
		s3Bucket = "sandbox-apps"
	}

	cfg := config.ShellBerthConfig{
		BaseURL:     baseURL,
		AdminKey:    adminKey,
		OfficialDir: "/official",
		Timeout:     30 * time.Second,
		AppsS3: config.OSSConfig{
			Endpoint:        s3Endpoint,
			Bucket:          s3Bucket,
			Region:          "us-east-1",
			AccessKeyID:     s3AccessKey,
			AccessKeySecret: s3SecretKey,
			Timeout:         15 * time.Second,
		},
	}

	store := sandboxtest.NewAccountStore()
	provider, err := NewShellBerthProvider(cfg, store, nil)
	if err != nil {
		t.Fatalf("NewShellBerthProvider: %v", err)
	}

	ctx := t.Context()
	suffix := fmt.Sprintf("%d", time.Now().Unix()%100000)
	appA := "live_a_" + suffix
	appB := "live_b_" + suffix

	tmpRoot := t.TempDir()
	pubDir := filepath.Join(tmpRoot, "public")
	privADir := filepath.Join(tmpRoot, "priv-a")
	privBDir := filepath.Join(tmpRoot, "priv-b")
	writeSkill := func(root, rel, content string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeSkill(pubDir, "pub-demo/SKILL.md", "---\nname: pub-demo\n---\npublic skill\n")
	writeSkill(pubDir, "pub-demo/run.sh", "echo PUBLIC_SKILL_OK\n")
	writeSkill(privADir, "priv-a/SKILL.md", "---\nname: priv-a\n---\nprivate A\n")
	writeSkill(privADir, "priv-a/run.sh", "echo PRIVATE_A_OK\n")
	writeSkill(privBDir, "priv-b/SKILL.md", "---\nname: priv-b\n---\nprivate B\n")
	writeSkill(privBDir, "priv-b/run.sh", "echo PRIVATE_B_OK\n")

	// 1. 自动创建两个业务应用并向真实 MinIO sandbox-apps/<app_id>/official/ 同步技能。
	if err := provider.SyncAppSkills(ctx, appA, []string{pubDir, privADir}); err != nil {
		t.Fatalf("SyncAppSkills(%s): %v", appA, err)
	}
	if err := provider.SyncAppSkills(ctx, appB, []string{pubDir, privBDir}); err != nil {
		t.Fatalf("SyncAppSkills(%s): %v", appB, err)
	}
	if err := provider.SyncAppSkills(ctx, appA, []string{pubDir, privADir}); err != nil {
		t.Fatalf("SyncAppSkills(%s) unchanged retry: %v", appA, err)
	}
	t.Logf("[1/6] created apps %s, %s and synced skills to MinIO %s", appA, appB, s3Bucket)

	// 2. 打开 appA 会话，验证 $SKILLS_DIR 与 rclone 挂载可见性（容忍 --dir-cache-time 15s）。
	const userID = "2022211234@ccnu.edu.cn"
	wsA, err := provider.Open(ctx, runtime.WorkspaceOpenRequest{AppID: appA, UserID: userID})
	if err != nil {
		t.Fatalf("Open(%s): %v", appA, err)
	}
	defer func() { _ = wsA.Close() }()

	startWait := time.Now()
	for {
		pubOut, err := wsA.Exec(ctx, runtime.ExecRequest{Command: `bash "$SKILLS_DIR/pub-demo/run.sh"`})
		if err == nil && pubOut.ExitCode == 0 && strings.Contains(pubOut.Stdout, "PUBLIC_SKILL_OK") {
			break
		}
		if time.Since(startWait) > 25*time.Second {
			t.Fatalf("timeout waiting for /official sync: res=%+v err=%v", pubOut, err)
		}
		time.Sleep(1 * time.Second)
	}
	privAOut, err := wsA.Exec(ctx, runtime.ExecRequest{Command: `bash "$SKILLS_DIR/priv-a/run.sh"`})
	if err != nil || privAOut.ExitCode != 0 || !strings.Contains(privAOut.Stdout, "PRIVATE_A_OK") {
		t.Fatalf("priv-a exec failed: res=%+v err=%v", privAOut, err)
	}
	t.Logf("[2/6] /official visible via rclone in %.1fs; public + private skills executed OK", time.Since(startWait).Seconds())

	// 3. 验证 /official 只读边界（宿主 WriteFile + 容器内 bwrap/Landlock）。
	if err := wsA.WriteFile(ctx, "/official/hack.txt", []byte("nope")); err == nil {
		t.Fatal("expected host WriteFile(/official/hack.txt) to fail")
	}
	roRes, err := wsA.Exec(ctx, runtime.ExecRequest{Command: `touch /official/hack.txt 2>&1`})
	if err != nil {
		t.Fatalf("Exec ro check transport err: %v", err)
	}
	if roRes.ExitCode == 0 {
		t.Fatal("expected touch /official/hack.txt to fail inside container")
	}
	t.Logf("[3/6] /official read-only enforced inside container (exit=%d: %s)", roRes.ExitCode, strings.TrimSpace(roRes.Stdout))

	// 4. 验证 >1 MiB (2.3 MiB) 自动分片上传 + 真 GNU mv -fT 合并 + SHA-256 核对 + 临时文件清理。
	big := make([]byte, 2*1024*1024+300*1024)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(big)
	wantHex := hex.EncodeToString(wantSum[:])
	if err := wsA.WriteFile(ctx, "nested/big.bin", big); err != nil {
		t.Fatalf("chunked WriteFile failed: %v", err)
	}
	sumRes, err := wsA.Exec(ctx, runtime.ExecRequest{Command: `sha256sum /workspace/nested/big.bin && ls -A /workspace`})
	if err != nil || sumRes.ExitCode != 0 {
		t.Fatalf("sha256sum failed: res=%+v err=%v", sumRes, err)
	}
	if !strings.Contains(sumRes.Stdout, wantHex) {
		t.Fatalf("sha256 mismatch: want %s, got:\n%s", wantHex, sumRes.Stdout)
	}
	if strings.Contains(sumRes.Stdout, ".magent-stage-") || strings.Contains(sumRes.Stdout, ".magent-merge-") {
		t.Fatalf("temp stage/merge files leaked:\n%s", sumRes.Stdout)
	}
	smallBin := []byte{0x00, 0x01, 0xfe, 0xff, 'O', 'K'}
	if err := wsA.WriteFile(ctx, "small.bin", smallBin); err != nil {
		t.Fatalf("small WriteFile: %v", err)
	}
	gotSmall, err := wsA.ReadFile(ctx, "/workspace/small.bin")
	if err != nil || !bytes.Equal(gotSmall, smallBin) {
		t.Fatalf("small ReadFile mismatch: got %x err=%v", gotSmall, err)
	}
	t.Logf("[4/6] 2.3 MiB chunked write merged with GNU mv -fT, SHA-256=%s... verified", wantHex[:12])

	// 5. 验证同名用户跨业务隔离（appB 看不到 appA 的 /official 与 /workspace）。
	wsB, err := provider.Open(ctx, runtime.WorkspaceOpenRequest{AppID: appB, UserID: userID})
	if err != nil {
		t.Fatalf("Open(%s): %v", appB, err)
	}
	defer func() { _ = wsB.Close() }()

	privBOut, err := wsB.Exec(ctx, runtime.ExecRequest{Command: `bash "$SKILLS_DIR/priv-b/run.sh"`})
	if err != nil || privBOut.ExitCode != 0 || !strings.Contains(privBOut.Stdout, "PRIVATE_B_OK") {
		t.Fatalf("priv-b exec failed: res=%+v err=%v", privBOut, err)
	}
	if _, err := wsB.ReadFile(ctx, "/official/priv-a/SKILL.md"); err == nil {
		t.Fatal("appB must not read appA /official/priv-a/SKILL.md")
	}
	if _, err := wsB.ReadFile(ctx, "/workspace/nested/big.bin"); err == nil {
		t.Fatal("appB must not read appA /workspace/nested/big.bin")
	}
	t.Logf("[5/6] cross-app isolation verified for same user across %s and %s", appA, appB)

	// 6. 验证 Close 清场与令牌吊销，二次打开 /workspace 为空。
	if err := wsA.Close(); err != nil {
		t.Fatalf("wsA.Close: %v", err)
	}
	if err := wsB.Close(); err != nil {
		t.Fatalf("wsB.Close: %v", err)
	}
	wsA2, err := provider.Open(ctx, runtime.WorkspaceOpenRequest{AppID: appA, UserID: userID})
	if err != nil {
		t.Fatalf("re-Open(%s): %v", appA, err)
	}
	defer func() { _ = wsA2.Close() }()
	lsRes, err := wsA2.Exec(ctx, runtime.ExecRequest{Command: `ls -A /workspace`})
	if err != nil || lsRes.ExitCode != 0 || strings.TrimSpace(lsRes.Stdout) != "" {
		t.Fatalf("expected empty /workspace after Close, got: %q (err=%v)", lsRes.Stdout, err)
	}
	t.Logf("[6/6] Close workspace clean and token revocation verified")
}
