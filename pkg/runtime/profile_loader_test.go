package runtime

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestParseAgentProfile(t *testing.T) {
	t.Run("yaml profile with inline multiline prompt", func(t *testing.T) {
		raw := []byte(`
name: coder
description: 代码助手
provider: openai
model: gpt-4o
thinkingLevel: medium
tools:
  - read
  - write
skills:
  - code-review
approval:
  default: ask
  rules:
    read: allow
    bash: deny
systemPrompt: |
  You are a senior Go engineer.
  Follow SOLID principles.
`)
		p, err := ParseAgentProfile(".yaml", raw, "fallback")
		if err != nil {
			t.Fatalf("ParseAgentProfile failed: %v", err)
		}
		if p.Name != "coder" || p.Provider != ai.ProviderID("openai") || p.Model != ai.ModelID("gpt-4o") {
			t.Fatalf("unexpected profile header: %+v", p)
		}
		if p.ThinkingLevel != ai.ThinkingLevel("medium") || len(p.Tools) != 2 || len(p.Skills) != 1 {
			t.Fatalf("unexpected tools/skills/thinking: %+v", p)
		}
		if p.Approval.Default != ApprovalAsk || p.Approval.Rules["read"] != ApprovalAllow || p.Approval.Rules["bash"] != ApprovalDeny {
			t.Fatalf("unexpected approval policy: %+v", p.Approval)
		}
		if p.SystemPrompt != "You are a senior Go engineer.\nFollow SOLID principles." {
			t.Fatalf("unexpected systemPrompt: %q", p.SystemPrompt)
		}
	})

	t.Run("yml profile falls back to defaultName and accepts relative systemPromptFile", func(t *testing.T) {
		raw := []byte("description: 审查助手\nsystemPromptFile: prompts/reviewer.md\n")
		p, err := ParseAgentProfile(".yml", raw, "reviewer")
		if err != nil {
			t.Fatalf("ParseAgentProfile(.yml) failed: %v", err)
		}
		if p.Name != "reviewer" {
			t.Fatalf("expected fallback name reviewer, got %q", p.Name)
		}
		if p.SystemPromptFile != "prompts/reviewer.md" {
			t.Fatalf("unexpected systemPromptFile: %q", p.SystemPromptFile)
		}
	})

	t.Run("invalid cases return ErrInvalidConfig", func(t *testing.T) {
		cases := []struct {
			name        string
			ext         string
			raw         string
			defaultName string
		}{
			{name: "unsupported md ext", ext: ".md", raw: "# prompt", defaultName: "a"},
			{name: "unsupported json ext", ext: ".json", raw: `{}`, defaultName: "a"},
			{name: "invalid yaml", ext: ".yml", raw: "name: [unclosed", defaultName: "a"},
			{name: "missing name", ext: ".yaml", raw: "description: no name", defaultName: ""},
			{name: "invalid approval action", ext: ".yaml", raw: "name: a\napproval:\n  default: auto", defaultName: "a"},
			{name: "both systemPrompt and systemPromptFile set", ext: ".yaml", raw: "name: a\nsystemPrompt: inline\nsystemPromptFile: a.md", defaultName: "a"},
			{name: "absolute systemPromptFile", ext: ".yaml", raw: "name: a\nsystemPromptFile: /etc/passwd", defaultName: "a"},
			{name: "escaping systemPromptFile", ext: ".yaml", raw: "name: a\nsystemPromptFile: ../secret.txt", defaultName: "a"},
			{name: "invalid cacheRetention", ext: ".yaml", raw: "name: a\ncacheRetention: medium", defaultName: "a"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := ParseAgentProfile(tc.ext, []byte(tc.raw), tc.defaultName); !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("expected ErrInvalidConfig, got %v", err)
				}
			})
		}
	})

	t.Run("valid cacheRetention values parse and preserve value", func(t *testing.T) {
		for _, want := range []ai.CacheRetention{"", ai.CacheRetentionNone, ai.CacheRetentionShort, ai.CacheRetentionLong} {
			raw := "name: a\n"
			if want != "" {
				raw += "cacheRetention: " + string(want) + "\n"
			}
			p, err := ParseAgentProfile(".yaml", []byte(raw), "a")
			if err != nil {
				t.Fatalf("ParseAgentProfile(%q) failed: %v", want, err)
			}
			if p.CacheRetention != want {
				t.Fatalf("CacheRetention = %q, want %q", p.CacheRetention, want)
			}
		}
	})
}

func TestLoadProfilesFromFS_And_Dir(t *testing.T) {
	t.Run("load yaml/yml and resolve systemPromptFile", func(t *testing.T) {
		fsys := fstest.MapFS{
			"profiles/alpha.yaml":      {Data: []byte("name: alpha\ndescription: first\nsystemPrompt: inline alpha\n")},
			"profiles/beta.yml":        {Data: []byte("description: second\nsystemPromptFile: prompts/beta.md\n")},
			"profiles/prompts/beta.md": {Data: []byte("Beta prompt from file\n")},
			"profiles/README.md":       {Data: []byte("non-profile markdown must be ignored")},
			"profiles/sub/nested.yml":  {Data: []byte("name: nested\n")},
		}

		profiles, err := LoadProfilesFromFS(fsys, "profiles")
		if err != nil {
			t.Fatalf("LoadProfilesFromFS failed: %v", err)
		}
		if len(profiles) != 2 {
			t.Fatalf("expected 2 profiles, got %d: %+v", len(profiles), profiles)
		}
		if profiles[0].Name != "alpha" || profiles[0].SystemPrompt != "inline alpha" {
			t.Fatalf("unexpected alpha profile: %+v", profiles[0])
		}
		if profiles[1].Name != "beta" || profiles[1].SystemPrompt != "Beta prompt from file" {
			t.Fatalf("unexpected beta profile: %+v", profiles[1])
		}
	})

	t.Run("missing systemPromptFile returns ErrNotExist", func(t *testing.T) {
		fsys := fstest.MapFS{
			"broken.yaml": {Data: []byte("name: broken\nsystemPromptFile: prompts/missing.md\n")},
		}
		if _, err := LoadProfilesFromFS(fsys, "."); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("expected fs.ErrNotExist, got %v", err)
		}
	})

	t.Run("duplicate profile name returns ErrDuplicateProfile", func(t *testing.T) {
		fsys := fstest.MapFS{
			"a.yaml": {Data: []byte("name: same\n")},
			"b.yml":  {Data: []byte("name: same\n")},
		}
		if _, err := LoadProfilesFromFS(fsys, "."); !errors.Is(err, ErrDuplicateProfile) {
			t.Fatalf("expected ErrDuplicateProfile, got %v", err)
		}
	})

	t.Run("load from local directory with external prompt file", func(t *testing.T) {
		dir := t.TempDir()
		promptsDir := filepath.Join(dir, "prompts")
		if err := os.MkdirAll(promptsDir, 0o755); err != nil {
			t.Fatalf("mkdir prompts failed: %v", err)
		}
		if err := os.WriteFile(filepath.Join(promptsDir, "helper.txt"), []byte("Hello from local file\n"), 0o644); err != nil {
			t.Fatalf("write prompt file failed: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "helper.yaml"), []byte("description: local\nsystemPromptFile: prompts/helper.txt\n"), 0o644); err != nil {
			t.Fatalf("write profile failed: %v", err)
		}

		profiles, err := LoadProfilesFromDir(dir)
		if err != nil {
			t.Fatalf("LoadProfilesFromDir failed: %v", err)
		}
		if len(profiles) != 1 || profiles[0].Name != "helper" || profiles[0].SystemPrompt != "Hello from local file" {
			t.Fatalf("unexpected profiles: %+v", profiles)
		}
	})

	t.Run("nil fs or empty dir returns ErrInvalidConfig", func(t *testing.T) {
		if _, err := LoadProfilesFromFS(nil, "."); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for nil fs, got %v", err)
		}
		if _, err := LoadProfilesFromDir("  "); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for empty dir, got %v", err)
		}
	})
}
