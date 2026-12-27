package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestMemorySkillRegistry(t *testing.T) {
	ctx := context.Background()
	reg := NewMemorySkillRegistry(
		Skill{SkillMeta: SkillMeta{Name: "alpha", Description: "first"}, Content: "alpha body"},
		Skill{SkillMeta: SkillMeta{Name: "", Description: "ignored"}, Content: "ignored"},
		Skill{SkillMeta: SkillMeta{Name: "beta", Description: "second"}, Content: "beta body"},
		Skill{SkillMeta: SkillMeta{Name: "alpha", Description: "updated"}, Content: "alpha body v2"},
	)

	metas, err := reg.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(metas) != 2 {
		t.Fatalf("expected 2 skills, got %d", len(metas))
	}
	if metas[0] != (SkillMeta{Name: "alpha", Description: "updated"}) ||
		metas[1] != (SkillMeta{Name: "beta", Description: "second"}) {
		t.Fatalf("unexpected metas order/content: %+v", metas)
	}

	got, err := reg.Get(ctx, "alpha")
	if err != nil {
		t.Fatalf("Get(alpha) failed: %v", err)
	}
	if got.Content != "alpha body v2" || got.Description != "updated" {
		t.Fatalf("unexpected skill: %+v", got)
	}

	if _, err := reg.Get(ctx, "missing"); !errors.Is(err, ErrUnknownSkill) {
		t.Fatalf("expected ErrUnknownSkill, got %v", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := reg.List(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := reg.Get(canceledCtx, "alpha"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// trackingFS 包装 fs.FS 以统计 Open/Read 与 ReadFile 的真实读取字节数，验证 List 阶段不会提前读取大段正文。
type trackingFS struct {
	inner         fs.FS
	readFileCalls atomic.Int32
	bytesRead     atomic.Int64
}

type trackingFile struct {
	fs.File
	bytesRead *atomic.Int64
}

func (f *trackingFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if n > 0 {
		f.bytesRead.Add(int64(n))
	}
	return n, err
}

type trackingReadDirFile struct {
	*trackingFile
	rdf fs.ReadDirFile
}

func (f *trackingReadDirFile) ReadDir(n int) ([]fs.DirEntry, error) {
	return f.rdf.ReadDir(n)
}

func (t *trackingFS) Open(name string) (fs.File, error) {
	f, err := t.inner.Open(name)
	if err != nil {
		return nil, err
	}
	tf := &trackingFile{File: f, bytesRead: &t.bytesRead}
	if rdf, ok := f.(fs.ReadDirFile); ok {
		return &trackingReadDirFile{trackingFile: tf, rdf: rdf}, nil
	}
	return tf, nil
}

func (t *trackingFS) ReadFile(name string) ([]byte, error) {
	t.readFileCalls.Add(1)
	data, err := fs.ReadFile(t.inner, name)
	if len(data) > 0 {
		t.bytesRead.Add(int64(len(data)))
	}
	return data, err
}

func TestFSSkillRegistry_MapFSAndLazyLoad(t *testing.T) {
	ctx := context.Background()
	largeBody := "# Code Review\nCheck SOLID principles.\n" + strings.Repeat("x", 32*1024)
	mapFS := fstest.MapFS{
		"skills/code-review/SKILL.md": {
			Data: []byte("---\nname: code-review\ndescription: Review code changes\n---\n\n" + largeBody + "\n"),
		},
		"skills/code-review/references/guide.md": {
			Data: []byte("helper doc that must not be indexed as a skill"),
		},
		"skills/tdd/SKILL.md": {
			Data: []byte("---\ndescription: Test driven workflow\n---\nWrite tests first.\n"),
		},
		"skills/quick.md": {
			Data: []byte("---\nname: quick-tip\ndescription: Single file skill\n---\nJust do it.\n"),
		},
	}

	tfs := &trackingFS{inner: mapFS}
	reg := NewSkillRegistryFromFS(tfs, "skills")

	metas, err := reg.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(metas) != 3 {
		t.Fatalf("expected 3 skills, got %d: %+v", len(metas), metas)
	}
	// List 仅流式读取 frontmatter，不应触发 ReadFile 且总读取字节数远小于 32KB 正文。
	if calls := tfs.readFileCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 full ReadFile calls during List, got %d", calls)
	}
	listBytes := tfs.bytesRead.Load()
	if listBytes == 0 || listBytes >= int64(len(largeBody))/2 {
		t.Fatalf("List read %d bytes, expected partial frontmatter read much smaller than %d-byte body", listBytes, len(largeBody))
	}

	// 按字典序验证索引（code-review/SKILL.md, quick.md, tdd/SKILL.md）
	if metas[0].Name != "code-review" || metas[0].Description != "Review code changes" {
		t.Fatalf("unexpected metas[0]: %+v", metas[0])
	}
	if metas[1].Name != "quick-tip" || metas[1].Description != "Single file skill" {
		t.Fatalf("unexpected metas[1]: %+v", metas[1])
	}
	if metas[2].Name != "tdd" || metas[2].Description != "Test driven workflow" {
		t.Fatalf("unexpected metas[2]: %+v", metas[2])
	}

	// Get 按需加载完整正文
	skill, err := reg.Get(ctx, "code-review")
	if err != nil {
		t.Fatalf("Get(code-review) failed: %v", err)
	}
	if tfs.readFileCalls.Load() != 1 {
		t.Fatalf("expected 1 ReadFile call on Get, got %d", tfs.readFileCalls.Load())
	}
	getBytes := tfs.bytesRead.Load() - listBytes
	if getBytes < int64(len(largeBody)) {
		t.Fatalf("Get read %d bytes, expected at least full body size %d", getBytes, len(largeBody))
	}
	if skill.Content != largeBody {
		t.Fatalf("unexpected skill content length: got %d, want %d", len(skill.Content), len(largeBody))
	}

	if _, err := reg.Get(ctx, "nonexistent"); !errors.Is(err, ErrUnknownSkill) {
		t.Fatalf("expected ErrUnknownSkill, got %v", err)
	}
}

func TestFSSkillRegistry_DirFSCompatibility(t *testing.T) {
	tmpDir := t.TempDir()
	skillDir := filepath.Join(tmpDir, "deploy")
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}
	content := "---\nname: deploy\ndescription: Deploy service\n---\nRun deploy script.\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(content), 0o644); err != nil {
		t.Fatalf("write SKILL.md failed: %v", err)
	}

	reg := NewSkillRegistryFromFS(os.DirFS(tmpDir), ".")
	ctx := context.Background()

	metas, err := reg.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(metas) != 1 || metas[0].Name != "deploy" {
		t.Fatalf("unexpected metas: %+v", metas)
	}

	skill, err := reg.Get(ctx, "deploy")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if skill.Content != "Run deploy script." {
		t.Fatalf("unexpected content: %q", skill.Content)
	}
}

func TestFSSkillRegistry_ErrorCases(t *testing.T) {
	ctx := context.Background()

	t.Run("nil fs returns ErrInvalidConfig", func(t *testing.T) {
		reg := NewSkillRegistryFromFS(nil, ".")
		if _, err := reg.List(ctx); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("unclosed frontmatter returns ErrInvalidConfig", func(t *testing.T) {
		fsys := fstest.MapFS{
			"bad/SKILL.md": {Data: []byte("---\nname: bad\nmissing closing fence")},
		}
		reg := NewSkillRegistryFromFS(fsys, ".")
		if _, err := reg.List(ctx); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("duplicate skill name returns ErrInvalidConfig", func(t *testing.T) {
		fsys := fstest.MapFS{
			"a/SKILL.md": {Data: []byte("---\nname: dup\n---\nbody a")},
			"b/SKILL.md": {Data: []byte("---\nname: dup\n---\nbody b")},
		}
		reg := NewSkillRegistryFromFS(fsys, ".")
		if _, err := reg.List(ctx); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})
}

func TestSkillRegistry_ConcurrentRead(t *testing.T) {
	ctx := context.Background()
	fsys := fstest.MapFS{
		"s1/SKILL.md": {Data: []byte("---\nname: s1\ndescription: d1\n---\nbody1")},
		"s2/SKILL.md": {Data: []byte("---\nname: s2\ndescription: d2\n---\nbody2")},
	}
	fsReg := NewSkillRegistryFromFS(fsys, ".")
	memReg := NewMemorySkillRegistry(
		Skill{SkillMeta: SkillMeta{Name: "s1", Description: "d1"}, Content: "body1"},
		Skill{SkillMeta: SkillMeta{Name: "s2", Description: "d2"}, Content: "body2"},
	)

	for _, reg := range []SkillRegistry{fsReg, memReg} {
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					if metas, err := reg.List(ctx); err != nil || len(metas) != 2 {
						t.Errorf("List = (%d, %v)", len(metas), err)
					}
					if sk, err := reg.Get(ctx, "s1"); err != nil || sk.Content != "body1" {
						t.Errorf("Get(s1) = (%+v, %v)", sk, err)
					}
				}
			}()
		}
		wg.Wait()
	}
}

func TestPrepareSkills(t *testing.T) {
	ctx := context.Background()
	reg := NewMemorySkillRegistry(
		Skill{SkillMeta: SkillMeta{Name: "repo-helper", Description: "探索仓库"}, Content: "先看目录再读文件"},
		Skill{SkillMeta: SkillMeta{Name: "hidden", Description: "未挂载技能"}, Content: "secret"},
	)

	prompt, metas, tool, err := PrepareSkills(ctx, reg, []string{"repo-helper", "repo-helper"})
	if err != nil {
		t.Fatalf("PrepareSkills failed: %v", err)
	}
	if len(metas) != 1 || metas[0].Name != "repo-helper" {
		t.Fatalf("unexpected metas: %+v", metas)
	}
	if !strings.Contains(prompt, "repo-helper: 探索仓库") || strings.Contains(prompt, "先看目录再读文件") {
		t.Fatalf("expected lightweight index prompt without body, got %q", prompt)
	}
	if tool == nil || tool.Declaration().Name != "load_skill" {
		t.Fatalf("expected load_skill tool")
	}

	res, err := tool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":"repo-helper"}`)}, nil)
	if err != nil || res.IsError || res.Content[0].(ai.TextContent).Text != "先看目录再读文件" {
		t.Fatalf("unexpected load_skill execute result: (%+v, %v)", res, err)
	}

	denied, err := tool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":"hidden"}`)}, nil)
	if err != nil || !denied.IsError {
		t.Fatalf("expected unmounted skill to be denied, got (%+v, %v)", denied, err)
	}

	if _, _, _, err := PrepareSkills(ctx, reg, []string{"missing"}); !errors.Is(err, ErrUnknownSkill) {
		t.Fatalf("expected ErrUnknownSkill, got %v", err)
	}
	if _, _, _, err := PrepareSkills(ctx, nil, []string{"repo-helper"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil registry, got %v", err)
	}
}
