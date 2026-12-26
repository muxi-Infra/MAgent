package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultAndValidate(t *testing.T) {
	var zero Config
	if err := zero.Validate(); err == nil {
		t.Fatal("未经 ApplyDefaults 的零值 Config 应校验失败")
	}

	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Default().Validate() 失败: %v", err)
	}
	if cfg.Server.Addr != ":8080" || cfg.Limits.ApprovalTimeout != 120*time.Second {
		t.Fatalf("默认值不符合预期: %+v", cfg)
	}
	if cfg.Limits.UserSandboxConcurrentRuns != 1 {
		t.Fatalf("单用户沙箱并发必须固定为 1, got=%d", cfg.Limits.UserSandboxConcurrentRuns)
	}

	cfg.Limits.UserSandboxConcurrentRuns = 5
	cfg.ApplyDefaults()
	if cfg.Limits.UserSandboxConcurrentRuns != 1 {
		t.Fatalf("ApplyDefaults 未收口 UserSandboxConcurrentRuns=1, got=%d", cfg.Limits.UserSandboxConcurrentRuns)
	}
}

func TestValidateRejectsInvalidTimezoneAndTimeout(t *testing.T) {
	badTZ := Default()
	badTZ.Server.Timezone = "Invalid/Zone"
	if err := badTZ.Validate(); err == nil {
		t.Fatal("期望非法时区被拒绝")
	}

	badTimeout := Default()
	badTimeout.Limits.MCPToolTimeout = 90 * time.Second
	if err := badTimeout.Validate(); err == nil {
		t.Fatal("期望超过 maxMcpToolTimeout 的 mcpToolTimeout 被拒绝")
	}
}

func TestLoadExpandsEnvAfterYAMLParseAndValidates(t *testing.T) {
	t.Setenv("TEST_MAGENT_MASTER_KEY", "k:special#value\nline2")
	cfgPath := filepath.Join(t.TempDir(), "server.yaml")
	raw := []byte("server:\n  masterKey: ${TEST_MAGENT_MASTER_KEY}\n")
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load 失败: %v", err)
	}
	if cfg.Server.MasterKey != "k:special#value\nline2" {
		t.Fatalf("MasterKey 未按值展开: %q", cfg.Server.MasterKey)
	}
}
