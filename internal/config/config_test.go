package config

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testBase64Key(fill byte) string {
	return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{fill}, 32))
}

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

	badTurns := Default()
	badTurns.Limits.MaxTurns = -1
	if err := badTurns.Validate(); err == nil {
		t.Fatal("期望负数 maxTurns 被拒绝")
	}
}

func TestValidateSSRFAndMasterKeys(t *testing.T) {
	t.Run("rejects invalid CIDR and domain", func(t *testing.T) {
		badCIDR := Default()
		badCIDR.SSRF.AllowedCIDRs = []string{"10.0.0.1"}
		if err := badCIDR.Validate(); err == nil {
			t.Fatal("期望缺少掩码的 CIDR 被拒绝")
		}

		badBlocked := Default()
		badBlocked.SSRF.BlockedCIDRs = []string{"not-a-cidr"}
		if err := badBlocked.Validate(); err == nil {
			t.Fatal("期望非法 blockedCidrs 被拒绝")
		}

		for _, domain := range []string{"", " ", "*", "*.", "https://api.openai.com", "api.openai.com/v1", "api.openai.com:443"} {
			badDomain := Default()
			badDomain.SSRF.AllowedDomains = []string{domain}
			if err := badDomain.Validate(); err == nil {
				t.Fatalf("期望非法域名 %q 被拒绝", domain)
			}
		}

		okSSRF := Default()
		okSSRF.SSRF.AllowedDomains = []string{"api.deepseek.com", "*.openai.com", "order-mcp.internal"}
		okSSRF.SSRF.AllowedCIDRs = []string{"10.20.0.0/16"}
		okSSRF.SSRF.BlockedCIDRs = []string{"169.254.169.254/32"}
		if err := okSSRF.Validate(); err != nil {
			t.Fatalf("合法 SSRF 配置不应失败: %v", err)
		}
	})

	t.Run("single and multi-version master keys", func(t *testing.T) {
		k1 := testBase64Key(0x11)
		k2 := testBase64Key(0x22)

		single := Default()
		single.Server.MasterKey = k1
		if err := single.Validate(); err != nil {
			t.Fatalf("单密钥配置应合法: %v", err)
		}
		ver, keys, err := single.Server.ResolveMasterKeys()
		if err != nil || ver != "v1" || len(keys) != 1 || len(keys["v1"]) != 32 {
			t.Fatalf("ResolveMasterKeys(single) = (%q, %d, %v)", ver, len(keys), err)
		}

		multi := Default()
		multi.Server.MasterKeys = map[string]string{"v1": k1, "v2": k2}
		multi.Server.ActiveKeyVersion = "v2"
		if err := multi.Validate(); err != nil {
			t.Fatalf("多版本密钥配置应合法: %v", err)
		}
		ver, keys, err = multi.Server.ResolveMasterKeys()
		if err != nil || ver != "v2" || len(keys) != 2 {
			t.Fatalf("ResolveMasterKeys(multi) = (%q, %d, %v)", ver, len(keys), err)
		}

		// 单密钥 masterKey 与非 v1 的 activeKeyVersion 混用必须拒绝，防止静默错标密钥版本。
		misVersioned := Default()
		misVersioned.Server.MasterKey = k1
		misVersioned.Server.ActiveKeyVersion = "v2"
		if err := misVersioned.Validate(); err == nil {
			t.Fatal("期望 masterKey 搭配 activeKeyVersion=v2 被拒绝")
		}

		// 同时配置 masterKey 与 masterKeys 必须拒绝。
		conflict := Default()
		conflict.Server.MasterKey = k1
		conflict.Server.MasterKeys = map[string]string{"v1": k1}
		if err := conflict.Validate(); err == nil {
			t.Fatal("期望 masterKey 与 masterKeys 冲突被拒绝")
		}

		// 多版本缺少 activeKeyVersion 必须拒绝。
		noActive := Default()
		noActive.Server.MasterKeys = map[string]string{"v1": k1, "v2": k2}
		if err := noActive.Validate(); err == nil {
			t.Fatal("期望多版本缺少 activeKeyVersion 被拒绝")
		}

		// 错误长度或非 Base64 密钥必须拒绝且不能回显明文。
		secretLeak := "SUPER_SECRET_RAW_KEY_DO_NOT_ECHO"
		badKey := Default()
		badKey.Server.MasterKey = secretLeak
		err = badKey.Validate()
		if err == nil {
			t.Fatal("期望非法 Base64 主密钥被拒绝")
		}
		if strings.Contains(err.Error(), secretLeak) {
			t.Fatalf("错误信息泄露了主密钥明文: %v", err)
		}

		shortKey := Default()
		shortKey.Server.MasterKey = base64.StdEncoding.EncodeToString([]byte("too-short-16byte"))
		if err := shortKey.Validate(); err == nil {
			t.Fatal("期望非 32 字节主密钥被拒绝")
		}

		badVer := Default()
		badVer.Server.MasterKeys = map[string]string{"v1:bad": k1}
		badVer.Server.ActiveKeyVersion = "v1:bad"
		if err := badVer.Validate(); err == nil {
			t.Fatal("期望包含冒号的版本名被拒绝")
		}
	})
}

func TestValidateForServe(t *testing.T) {
	cfg := Default()
	if err := cfg.ValidateForServe(); err == nil {
		t.Fatal("缺少必填项的默认配置不应通过 ValidateForServe")
	}

	cfg.Server.AdminToken = "adm-secret"
	cfg.Server.MasterKey = testBase64Key(0x33)
	cfg.MySQL.DSN = "user:pass@tcp(127.0.0.1:3306)/magent?parseTime=true"
	if err := cfg.ValidateForServe(); err != nil {
		t.Fatalf("完备基础生产配置应通过 ValidateForServe: %v", err)
	}

	// OSS 配置半残必须拒绝。
	halfOSS := cfg
	halfOSS.OSS.Endpoint = "https://oss-cn-hangzhou.aliyuncs.com"
	if err := halfOSS.ValidateForServe(); err == nil {
		t.Fatal("期望不完整的 OSS 配置被拒绝")
	}

	// ShellBerth 缺少 adminKey 或非法 scheme 必须拒绝。
	halfSB := cfg
	halfSB.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	if err := halfSB.ValidateForServe(); err == nil {
		t.Fatal("期望缺少 adminKey 的 ShellBerth 配置被拒绝")
	}

	badSBURL := cfg
	badSBURL.ShellBerth.BaseURL = "ftp://shellberth.internal"
	badSBURL.ShellBerth.AdminKey = "sb-key"
	if err := badSBURL.ValidateForServe(); err == nil {
		t.Fatal("期望非 http/https 的 ShellBerth BaseURL 被拒绝")
	}

	portOnlySB := cfg
	portOnlySB.ShellBerth.BaseURL = "http://:8080"
	portOnlySB.ShellBerth.AdminKey = "sb-key"
	if err := portOnlySB.ValidateForServe(); err == nil {
		t.Fatal("期望仅含端口无主机名的 ShellBerth BaseURL 被拒绝")
	}

	// MySQL DSN 缺库名或非法均不得放行，且不得回显密码。
	emptyDB := cfg
	emptyDB.MySQL.DSN = "user:MY_DB_SECRET_999@tcp(127.0.0.1:3306)/"
	if err := emptyDB.ValidateForServe(); err == nil {
		t.Fatal("期望空库名 DSN 被拒绝")
	} else if strings.Contains(err.Error(), "MY_DB_SECRET_999") {
		t.Fatalf("错误信息泄露了 DSN 密码: %v", err)
	}

	badDSN := cfg
	badDSN.MySQL.DSN = "user:MY_DB_SECRET_999@tcp(127.0.0.1:3306)"
	err := badDSN.ValidateForServe()
	if err == nil {
		t.Fatal("期望缺少库名斜杠的 DSN 被拒绝")
	}
	if strings.Contains(err.Error(), "MY_DB_SECRET_999") {
		t.Fatalf("错误信息泄露了 DSN 密码: %v", err)
	}
}

func TestLoadExpandsEnvAfterYAMLParseAndValidates(t *testing.T) {
	t.Setenv("TEST_MAGENT_ADMIN_TOKEN", "k:special#value\nline2")
	t.Setenv("TEST_MAGENT_KEY_V1", testBase64Key(0x44))
	cfgPath := filepath.Join(t.TempDir(), "server.yaml")
	raw := []byte("server:\n  adminToken: ${TEST_MAGENT_ADMIN_TOKEN}\n  masterKeys:\n    v1: ${TEST_MAGENT_KEY_V1}\n  activeKeyVersion: v1\n")
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load 失败: %v", err)
	}
	if cfg.Server.AdminToken != "k:special#value\nline2" {
		t.Fatalf("AdminToken 未按值展开: %q", cfg.Server.AdminToken)
	}
	ver, keys, err := cfg.Server.ResolveMasterKeys()
	if err != nil || ver != "v1" || len(keys["v1"]) != 32 {
		t.Fatalf("ResolveMasterKeys 失败: ver=%q err=%v", ver, err)
	}
}

func TestServerExampleYAMLValidates(t *testing.T) {
	t.Setenv("MAGENT_ADMIN_TOKEN", "example-admin-token")
	t.Setenv("MAGENT_MASTER_KEY", testBase64Key(0x55))
	t.Setenv("MAGENT_MYSQL_DSN", "root:pass@tcp(127.0.0.1:3306)/magent?parseTime=true")
	t.Setenv("MAGENT_OSS_ACCESS_KEY_ID", "")
	t.Setenv("MAGENT_OSS_ACCESS_KEY_SECRET", "")
	t.Setenv("MAGENT_SHELLBERTH_ADMIN_KEY", "")

	cfg, err := Load(filepath.Join("..", "..", "configs", "server.example.yaml"))
	if err != nil {
		t.Fatalf("Load(configs/server.example.yaml) 失败: %v", err)
	}
	if cfg.Limits.ApprovalTimeout != 120*time.Second {
		t.Fatalf("example approvalTimeout = %s, want 120s", cfg.Limits.ApprovalTimeout)
	}
	if err := cfg.ValidateForServe(); err != nil {
		t.Fatalf("server.example.yaml ValidateForServe 失败: %v", err)
	}
}

func TestLoadRejectsExplicitNegativeDurationsAndLimits(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "neg.yaml")
	if err := os.WriteFile(cfgPath, []byte("nacos:\n  skillTTL: -5m\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(cfgPath); err == nil {
		t.Fatal("期望 YAML 中显式负数 skillTTL 被拒绝而非静默覆写")
	}
}
