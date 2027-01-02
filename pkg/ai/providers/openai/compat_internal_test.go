package openai

import (
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestResolveCacheRequestPolicy(t *testing.T) {
	t.Run("compat modes and URL boundaries", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "")
		cases := []struct {
			name          string
			baseURL       string
			mode          PromptCacheKeyMode
			retention     ai.CacheRetention
			wantSendKey   bool
			wantRetention string
			wantDiag      bool
		}{
			{"disabled downgrades long on official", "https://api.openai.com/v1", PromptCacheKeyDisabled, ai.CacheRetentionLong, false, "", true},
			{"disabled suppresses key on short", "https://api.openai.com/v1", PromptCacheKeyDisabled, ai.CacheRetentionShort, false, "", false},
			{"enabled sends 24h on third-party", "https://proxy.example.com/v1", PromptCacheKeyEnabled, ai.CacheRetentionLong, true, "24h", false},
			{"enabled still respects none", "https://proxy.example.com/v1", PromptCacheKeyEnabled, ai.CacheRetentionNone, false, "", false},
			{"auto empty defaults to official", "", PromptCacheKeyAuto, ai.CacheRetentionLong, true, "24h", false},
			{"auto official with port and uppercase", "HTTPS://API.OPENAI.COM:443/v1", PromptCacheKeyAuto, ai.CacheRetentionLong, true, "24h", false},
			{"auto rejects proxy path containing host", "https://gateway.internal/api.openai.com/v1", PromptCacheKeyAuto, ai.CacheRetentionLong, false, "", true},
			{"auto rejects spoofed subdomain prefix", "https://api.openai.com.proxy.internal/v1", PromptCacheKeyAuto, ai.CacheRetentionLong, false, "", true},
			{"auto rejects spoofed suffix host", "https://not-api.openai.com/v1", PromptCacheKeyAuto, ai.CacheRetentionLong, false, "", true},
			{"auto rejects query containing host", "https://proxy.example.com/v1?upstream=api.openai.com", PromptCacheKeyAuto, ai.CacheRetentionLong, false, "", true},
			{"auto rejects invalid URL", "://bad-url", PromptCacheKeyAuto, ai.CacheRetentionLong, false, "", true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := resolveCacheRequestPolicy(
					&ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", BaseURL: tc.baseURL}},
					ai.StreamOptions{SessionID: "s1", Cache: ai.CacheOptions{Retention: tc.retention}},
					Compat{PromptCacheKeyMode: tc.mode}.Resolve(),
				)
				if got.sendKey != tc.wantSendKey || got.retentionValue != tc.wantRetention {
					t.Fatalf("policy = {sendKey:%v retention:%q}, want {sendKey:%v retention:%q}", got.sendKey, got.retentionValue, tc.wantSendKey, tc.wantRetention)
				}
				if tc.wantDiag && (got.diagnostic == nil || got.diagnostic.Code != ai.DiagnosticCodeCacheRetentionDowngraded) {
					t.Fatalf("diagnostic = %+v, want %q", got.diagnostic, ai.DiagnosticCodeCacheRetentionDowngraded)
				}
				if !tc.wantDiag && got.diagnostic != nil {
					t.Fatalf("unexpected diagnostic: %+v", got.diagnostic)
				}
			})
		}
	})

	t.Run("process OPENAI_BASE_URL env fallback", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "https://llmproxy.muxixyz.com/v1")
		got := resolveCacheRequestPolicy(
			&ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5"}},
			ai.StreamOptions{SessionID: "s1", Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong}},
			Compat{}.Resolve(),
		)
		if got.sendKey || got.retentionValue != "" || got.diagnostic == nil || got.diagnostic.Code != ai.DiagnosticCodeCacheRetentionDowngraded {
			t.Fatalf("got %+v, want downgraded without key/retention", got)
		}
	})

	t.Run("diagnostic redacts URL credentials, query, and fragment", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "")
		got := resolveCacheRequestPolicy(
			&ai.Model{BaseModel: ai.BaseModel{ID: "custom", BaseURL: "https://user:supersecret@proxy.example.com/v1?api-key=sk-secret#frag"}},
			ai.StreamOptions{SessionID: "s1", Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong}},
			Compat{}.Resolve(),
		)
		if got.diagnostic == nil {
			t.Fatal("expected downgrade diagnostic")
		}
		for _, secret := range []string{"user", "supersecret", "api-key", "sk-secret", "frag"} {
			if strings.Contains(got.diagnostic.Message, secret) {
				t.Fatalf("diagnostic leaked %q: %s", secret, got.diagnostic.Message)
			}
		}
		if !strings.Contains(got.diagnostic.Message, "https://proxy.example.com/v1") {
			t.Fatalf("diagnostic missing sanitized host/path: %s", got.diagnostic.Message)
		}
	})
}
