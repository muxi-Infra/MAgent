package config

import (
	"strings"
	"testing"
)

func TestParseNacosDSN_Valid(t *testing.T) {
	dsn := "10.0.0.10:8848?namespace=magent-prod&username=nacos&password=secret%231&group=MAGENT_GROUP&dataId=server.yaml"
	got, err := ParseNacosDSN(dsn)
	if err != nil {
		t.Fatalf("ParseNacosDSN returned unexpected error: %v", err)
	}
	if got.Nacos.ServerAddr != "10.0.0.10:8848" {
		t.Fatalf("ServerAddr = %q, want 10.0.0.10:8848", got.Nacos.ServerAddr)
	}
	if got.Nacos.Namespace != "magent-prod" {
		t.Fatalf("Namespace = %q, want magent-prod", got.Nacos.Namespace)
	}
	if got.Nacos.Username != "nacos" || got.Nacos.Password != "secret#1" {
		t.Fatalf("Username/Password mismatch: %q / %q", got.Nacos.Username, got.Nacos.Password)
	}
	if got.Group != "MAGENT_GROUP" || got.DataID != "server.yaml" {
		t.Fatalf("Group/DataID mismatch: %q / %q", got.Group, got.DataID)
	}
}

func TestParseNacosDSN_PublicNamespaceNormalized(t *testing.T) {
	got, err := ParseNacosDSN("nacos.internal:8848?namespace=public&group=DEFAULT_GROUP&dataId=magent.yaml")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Nacos.Namespace != "" {
		t.Fatalf("Namespace = %q, want empty string for public namespace", got.Nacos.Namespace)
	}
}

func TestParseNacosDSN_InvalidAndRedacted(t *testing.T) {
	tests := []struct {
		name string
		dsn  string
	}{
		{name: "empty", dsn: "   "},
		{name: "missing server", dsn: "?group=G&dataId=D"},
		{name: "missing query", dsn: "127.0.0.1:8848"},
		{name: "missing group", dsn: "127.0.0.1:8848?dataId=server.yaml&password=topsecret"},
		{name: "missing dataId", dsn: "127.0.0.1:8848?group=DEFAULT_GROUP&password=topsecret"},
		{name: "unpaired username", dsn: "127.0.0.1:8848?group=G&dataId=D&username=nacos"},
		{name: "unpaired accessKey", dsn: "127.0.0.1:8848?group=G&dataId=D&secretKey=topsecret"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseNacosDSN(tc.dsn)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if strings.Contains(err.Error(), "topsecret") {
				t.Fatalf("error message leaked secret: %v", err)
			}
		})
	}
}

func TestParse_ExpandsEnvAndAppliesDefaults(t *testing.T) {
	t.Setenv("TEST_MAGENT_ADMIN_TOKEN", "adm-from-env")
	raw := []byte(`
server:
  adminToken: "${TEST_MAGENT_ADMIN_TOKEN}"
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Server.AdminToken != "adm-from-env" {
		t.Fatalf("AdminToken = %q, want adm-from-env", cfg.Server.AdminToken)
	}
	if cfg.Server.Addr != ":8080" {
		t.Fatalf("Addr = %q, want default :8080", cfg.Server.Addr)
	}
}
