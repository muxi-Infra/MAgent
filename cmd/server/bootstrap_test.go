package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestLoadServerConfig_NacosSuccess(t *testing.T) {
	t.Setenv("TEST_BOOT_TOKEN", "boot-token-123")
	called := false
	fetcher := func(_ context.Context, boot config.NacosBootstrapConfig) (string, error) {
		called = true
		if boot.Group != "MAGENT" || boot.DataID != "server.yaml" {
			t.Fatalf("unexpected boot target: %+v", boot)
		}
		return "server:\n  adminToken: \"${TEST_BOOT_TOKEN}\"\n", nil
	}

	cfg, source, err := loadServerConfig(
		context.Background(),
		"/should/not/be/read.yaml",
		"127.0.0.1:8848?namespace=prod&group=MAGENT&dataId=server.yaml",
		fetcher,
	)
	if err != nil {
		t.Fatalf("loadServerConfig failed: %v", err)
	}
	if !called {
		t.Fatal("expected nacos fetcher to be called")
	}
	if source != "nacos:MAGENT/server.yaml" {
		t.Fatalf("source = %q, want nacos:MAGENT/server.yaml", source)
	}
	if cfg.Server.AdminToken != "boot-token-123" {
		t.Fatalf("AdminToken = %q, want boot-token-123", cfg.Server.AdminToken)
	}
}

func TestLoadServerConfig_NacosFailFastNoFileFallback(t *testing.T) {
	// 即使提供了合法本地文件，设置了 MAGENT_NACOS_DSN 但拉取失败时也必须直接报错，不得静默回退。
	tmpFile := filepath.Join(t.TempDir(), "server.yaml")
	if err := os.WriteFile(tmpFile, []byte("server:\n  adminToken: local-fallback\n"), 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	t.Run("fetch error", func(t *testing.T) {
		fetcher := func(context.Context, config.NacosBootstrapConfig) (string, error) {
			return "", errors.New("connection refused")
		}
		_, _, err := loadServerConfig(
			context.Background(),
			tmpFile,
			"127.0.0.1:8848?group=MAGENT&dataId=server.yaml",
			fetcher,
		)
		if err == nil || !strings.Contains(err.Error(), "connection refused") {
			t.Fatalf("expected fetch error, got: %v", err)
		}
	})

	t.Run("empty content", func(t *testing.T) {
		fetcher := func(context.Context, config.NacosBootstrapConfig) (string, error) {
			return "   \n", nil
		}
		_, _, err := loadServerConfig(
			context.Background(),
			tmpFile,
			"127.0.0.1:8848?group=MAGENT&dataId=server.yaml",
			fetcher,
		)
		if err == nil || !strings.Contains(err.Error(), "empty server config") {
			t.Fatalf("expected empty config error, got: %v", err)
		}
	})
}

func TestLoadServerConfig_FileFallbackWhenNoNacosDSN(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "server.yaml")
	if err := os.WriteFile(tmpFile, []byte("server:\n  adminToken: local-token\n"), 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	fetcher := func(context.Context, config.NacosBootstrapConfig) (string, error) {
		t.Fatal("fetcher must not be called when MAGENT_NACOS_DSN is empty")
		return "", nil
	}

	cfg, source, err := loadServerConfig(context.Background(), tmpFile, "", fetcher)
	if err != nil {
		t.Fatalf("loadServerConfig failed: %v", err)
	}
	if source != "file:"+tmpFile {
		t.Fatalf("source = %q, want file:%s", source, tmpFile)
	}
	if cfg.Server.AdminToken != "local-token" {
		t.Fatalf("AdminToken = %q, want local-token", cfg.Server.AdminToken)
	}
}
