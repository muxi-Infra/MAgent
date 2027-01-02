package openai

import (
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestResolveCacheRequestPolicyCompatModes(t *testing.T) {
	thirdParty := &ai.Model{BaseModel: ai.BaseModel{ID: "custom", BaseURL: "https://proxy.example.com/v1"}}
	official := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", BaseURL: "https://api.openai.com/v1"}}

	cases := []struct {
		name          string
		model         *ai.Model
		mode          PromptCacheKeyMode
		retention     ai.CacheRetention
		sessionID     string
		wantSendKey   bool
		wantRetention string
		wantDiag      bool
	}{
		{
			name:          "disabled mode suppresses key and downgrades long even on official endpoint",
			model:         official,
			mode:          PromptCacheKeyDisabled,
			retention:     ai.CacheRetentionLong,
			sessionID:     "s1",
			wantSendKey:   false,
			wantRetention: "",
			wantDiag:      true,
		},
		{
			name:          "disabled mode suppresses key on short without downgrade diagnostic",
			model:         official,
			mode:          PromptCacheKeyDisabled,
			retention:     ai.CacheRetentionShort,
			sessionID:     "s1",
			wantSendKey:   false,
			wantRetention: "",
			wantDiag:      false,
		},
		{
			name:          "enabled mode sends key and 24h on third-party endpoint for long",
			model:         thirdParty,
			mode:          PromptCacheKeyEnabled,
			retention:     ai.CacheRetentionLong,
			sessionID:     "s2",
			wantSendKey:   true,
			wantRetention: "24h",
			wantDiag:      false,
		},
		{
			name:          "enabled mode still respects none",
			model:         thirdParty,
			mode:          PromptCacheKeyEnabled,
			retention:     ai.CacheRetentionNone,
			sessionID:     "s2",
			wantSendKey:   false,
			wantRetention: "",
			wantDiag:      false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compat := Compat{PromptCacheKeyMode: tc.mode}.Resolve()
			got := resolveCacheRequestPolicy(tc.model, ai.StreamOptions{
				SessionID: tc.sessionID,
				Cache:     ai.CacheOptions{Retention: tc.retention},
			}, compat)
			if got.sendKey != tc.wantSendKey || got.retentionValue != tc.wantRetention {
				t.Fatalf("policy = {sendKey:%v retention:%q}, want {sendKey:%v retention:%q}", got.sendKey, got.retentionValue, tc.wantSendKey, tc.wantRetention)
			}
			if tc.wantDiag {
				if got.diagnostic == nil || got.diagnostic.Code != ai.DiagnosticCodeCacheRetentionDowngraded {
					t.Fatalf("diagnostic = %+v, want %q", got.diagnostic, ai.DiagnosticCodeCacheRetentionDowngraded)
				}
			} else if got.diagnostic != nil {
				t.Fatalf("unexpected diagnostic: %+v", got.diagnostic)
			}
		})
	}
}

func TestResolveCacheRequestPolicyURLBoundariesEnvAndRedaction(t *testing.T) {
	t.Run("hostname matching rejects spoofed proxy URLs and accepts official variants", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "")
		cases := []struct {
			name         string
			baseURL      string
			wantOfficial bool
		}{
			{name: "empty defaults to official", baseURL: "", wantOfficial: true},
			{name: "standard official", baseURL: "https://api.openai.com/v1", wantOfficial: true},
			{name: "official with explicit port and uppercase", baseURL: "HTTPS://API.OPENAI.COM:443/v1", wantOfficial: true},
			{name: "proxy path containing api.openai.com", baseURL: "https://gateway.internal/api.openai.com/v1", wantOfficial: false},
			{name: "spoofed subdomain prefix", baseURL: "https://api.openai.com.proxy.internal/v1", wantOfficial: false},
			{name: "spoofed suffix host", baseURL: "https://not-api.openai.com/v1", wantOfficial: false},
			{name: "query string containing api.openai.com", baseURL: "https://proxy.example.com/v1?upstream=api.openai.com", wantOfficial: false},
			{name: "invalid URL", baseURL: "://bad-url", wantOfficial: false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", BaseURL: tc.baseURL}}
				got := resolveCacheRequestPolicy(mdl, ai.StreamOptions{
					SessionID: "sess-1",
					Cache:     ai.CacheOptions{Retention: ai.CacheRetentionLong},
				}, Compat{}.Resolve())
				if tc.wantOfficial {
					if !got.sendKey || got.retentionValue != "24h" || got.diagnostic != nil {
						t.Fatalf("official URL %q got %+v, want sendKey=true retention=24h diag=nil", tc.baseURL, got)
					}
				} else {
					if got.sendKey || got.retentionValue != "" || got.diagnostic == nil || got.diagnostic.Code != ai.DiagnosticCodeCacheRetentionDowngraded {
						t.Fatalf("non-official URL %q got %+v, want sendKey=false retention=\"\" downgrade diag", tc.baseURL, got)
					}
				}
			})
		}
	})

	t.Run("process OPENAI_BASE_URL env fallback aligns with openai-go SDK", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "https://llmproxy.muxixyz.com/v1")
		mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5"}}
		got := resolveCacheRequestPolicy(mdl, ai.StreamOptions{
			SessionID: "sess-env",
			Cache:     ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}, Compat{}.Resolve())
		if got.sendKey || got.retentionValue != "" || got.diagnostic == nil || got.diagnostic.Code != ai.DiagnosticCodeCacheRetentionDowngraded {
			t.Fatalf("third-party process OPENAI_BASE_URL got %+v, want downgraded without key/retention", got)
		}
	})

	t.Run("downgrade diagnostic redacts URL userinfo, query, and fragment", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "")
		mdl := &ai.Model{BaseModel: ai.BaseModel{
			ID:      "custom",
			BaseURL: "https://user:supersecret@proxy.example.com/v1?api-key=sk-secret#frag",
		}}
		got := resolveCacheRequestPolicy(mdl, ai.StreamOptions{
			SessionID: "sess-secret",
			Cache:     ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}, Compat{}.Resolve())
		if got.diagnostic == nil {
			t.Fatal("expected downgrade diagnostic")
		}
		for _, secret := range []string{"user", "supersecret", "api-key", "sk-secret", "frag"} {
			if strings.Contains(got.diagnostic.Message, secret) {
				t.Fatalf("diagnostic leaked sensitive URL component %q: %s", secret, got.diagnostic.Message)
			}
		}
		if !strings.Contains(got.diagnostic.Message, "https://proxy.example.com/v1") {
			t.Fatalf("diagnostic missing sanitized endpoint host/path: %s", got.diagnostic.Message)
		}
	})
}
