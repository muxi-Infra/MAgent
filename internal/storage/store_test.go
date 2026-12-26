package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPlatformSchemaSQLContainsAllNineTables(t *testing.T) {
	wantTables := []string{
		"platform_apps",
		"platform_app_configs",
		"platform_app_snapshots",
		"platform_sandbox_accounts",
		"platform_sessions",
		"platform_runs",
		"platform_daily_usage",
		"platform_usage_logs",
		"platform_approval_logs",
	}
	for _, tbl := range wantTables {
		if !strings.Contains(PlatformSchemaSQL, "CREATE TABLE IF NOT EXISTS "+tbl) {
			t.Fatalf("PlatformSchemaSQL 缺少表 %s", tbl)
		}
	}
	// 确认关键新增列已同步。
	for _, col := range []string{"provider_configs", "mcp_configs", "max_concurrent_runs", "usage_type", "cache_read_tokens"} {
		if !strings.Contains(PlatformSchemaSQL, col) {
			t.Fatalf("PlatformSchemaSQL 缺少列 %s", col)
		}
	}
}

func TestOffloadRepoFailClosedOnNilClientAndEmptySession(t *testing.T) {
	if _, err := NewOffloadRepo(nil, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewOffloadRepo(nil) = %v, want ErrInvalidInput", err)
	}

	// 空 sessionID 用于 Runtime 工具自省占位时必须拒绝一切读写。
	var repo OffloadRepo
	sentinel := repo.ForSession("app-1", "")
	ctx := context.Background()
	if _, err := sentinel.Save(ctx, "s1", "tc1", "data"); !errors.Is(err, ErrOffloadAccessDenied) {
		t.Fatalf("Save with empty session scope = %v, want ErrOffloadAccessDenied", err)
	}
	if _, err := sentinel.Read(ctx, "app-1/s1/tc1", 0, 10); !errors.Is(err, ErrOffloadAccessDenied) {
		t.Fatalf("Read with empty session scope = %v, want ErrOffloadAccessDenied", err)
	}
}
