package registry

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLocalSkillResolveRoot(t *testing.T) {
	root := t.TempDir()
	subDir := filepath.Join(root, "test-app")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("mkdir subDir: %v", err)
	}
	outside := t.TempDir()
	symlinkSub := filepath.Join(root, "escape-link")
	if err := os.Symlink(outside, symlinkSub); err != nil {
		t.Fatalf("symlink escape: %v", err)
	}
	rootLink := filepath.Join(t.TempDir(), "root-link")
	if err := os.Symlink(root, rootLink); err != nil {
		t.Fatalf("symlink root: %v", err)
	}

	cases := []struct {
		name    string
		rootDir string
		relDir  string
		want    string
		wantErr bool
	}{
		{name: "valid subdir", rootDir: root, relDir: "test-app", want: subDir},
		{name: "empty dir uses root", rootDir: root, relDir: "", want: root},
		{name: "dot dir uses root", rootDir: root, relDir: ".", want: root},
		{name: "empty rootDir rejected", rootDir: "", relDir: "test-app", wantErr: true},
		{name: "symlink rootDir rejected", rootDir: rootLink, relDir: "test-app", wantErr: true},
		{name: "absolute relDir rejected", rootDir: root, relDir: subDir, wantErr: true},
		{name: "parent traversal rejected", rootDir: root, relDir: "../outside", wantErr: true},
		{name: "nested traversal rejected", rootDir: root, relDir: "test-app/../../outside", wantErr: true},
		{name: "symlink subdir rejected", rootDir: root, relDir: "escape-link", wantErr: true},
		{name: "missing subdir rejected", rootDir: root, relDir: "missing", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveLocalSkillRoot(tc.rootDir, tc.relDir)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got path %q", got)
				}
				if !errors.Is(err, ErrConfigValidation) {
					t.Fatalf("expected ErrConfigValidation, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			wantAbs, _ := filepath.Abs(tc.want)
			if got != wantAbs {
				t.Fatalf("expected %q, got %q", wantAbs, got)
			}
		})
	}
}

func TestLocalSkillResolveDirAndHash(t *testing.T) {
	sourceDir := t.TempDir()
	skillDir := filepath.Join(sourceDir, "demo-skill")
	if err := os.MkdirAll(filepath.Join(skillDir, "scripts"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	skillMD := filepath.Join(skillDir, "SKILL.md")
	scriptFile := filepath.Join(skillDir, "scripts", "run.sh")
	if err := os.WriteFile(skillMD, []byte("---\nname: demo-skill\ndescription: demo\n---\nbody\n"), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
	if err := os.WriteFile(scriptFile, []byte("#!/bin/sh\necho ok\n"), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	resolved, err := resolveLocalSkillDir(sourceDir, "demo-skill")
	if err != nil {
		t.Fatalf("resolveLocalSkillDir failed: %v", err)
	}
	if resolved != skillDir {
		t.Fatalf("expected %q, got %q", skillDir, resolved)
	}

	// 不存在的技能返回 ErrNotFound，便于多源匹配继续查找下一个源
	if _, err := resolveLocalSkillDir(sourceDir, "not-found"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing skill, got %v", err)
	}
	// 非法技能名返回 ErrConfigValidation
	if _, err := resolveLocalSkillDir(sourceDir, "../escape"); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected ErrConfigValidation for invalid skill name, got %v", err)
	}

	// 缺少 SKILL.md 返回 ErrConfigValidation
	noMD := filepath.Join(sourceDir, "no-md")
	if err := os.MkdirAll(noMD, 0o755); err != nil {
		t.Fatalf("mkdir no-md: %v", err)
	}
	if _, err := resolveLocalSkillDir(sourceDir, "no-md"); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected ErrConfigValidation when SKILL.md missing, got %v", err)
	}

	// 哈希忽略 mtime 变化，内容变更时哈希随之变化
	h1, err := hashLocalSkillDir(skillDir)
	if err != nil || h1 == "" {
		t.Fatalf("hashLocalSkillDir h1 failed: hash=%q err=%v", h1, err)
	}
	future := time.Now().Add(2 * time.Hour)
	if err := os.Chtimes(skillMD, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	h2, err := hashLocalSkillDir(skillDir)
	if err != nil || h2 != h1 {
		t.Fatalf("expected hash stable across mtime change: h1=%q h2=%q err=%v", h1, h2, err)
	}
	if err := os.WriteFile(scriptFile, []byte("#!/bin/sh\necho v2\n"), 0o644); err != nil {
		t.Fatalf("update script: %v", err)
	}
	h3, err := hashLocalSkillDir(skillDir)
	if err != nil || h3 == h1 {
		t.Fatalf("expected hash change after content edit: h1=%q h3=%q err=%v", h1, h3, err)
	}

	// 内部包含符号链接必须被拒绝
	if err := os.Symlink("/etc/hosts", filepath.Join(skillDir, "evil-link")); err != nil {
		t.Fatalf("symlink evil: %v", err)
	}
	if _, err := hashLocalSkillDir(skillDir); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected ErrConfigValidation on symlink inside skill dir, got %v", err)
	}
}

func TestLocalSkillCopyTreeReadOnlyPreservesSource(t *testing.T) {
	src := t.TempDir()
	srcFile := filepath.Join(src, "SKILL.md")
	if err := os.WriteFile(srcFile, []byte("original"), 0o644); err != nil {
		t.Fatalf("write src: %v", err)
	}
	srcInfoBefore, err := os.Stat(srcFile)
	if err != nil {
		t.Fatalf("stat src: %v", err)
	}

	dst := filepath.Join(t.TempDir(), "view", "demo-skill")
	if err := copyTreeReadOnly(src, dst); err != nil {
		t.Fatalf("copyTreeReadOnly failed: %v", err)
	}
	if err := makeTreeReadOnly(dst, true); err != nil {
		t.Fatalf("makeTreeReadOnly failed: %v", err)
	}
	if err := removeReadOnlyPath(dst); err != nil {
		t.Fatalf("removeReadOnlyPath failed: %v", err)
	}

	// 源文件权限与内容必须完全不受视图 chmod 与删除的影响
	srcInfoAfter, err := os.Stat(srcFile)
	if err != nil {
		t.Fatalf("source file should still exist: %v", err)
	}
	if srcInfoAfter.Mode().Perm() != srcInfoBefore.Mode().Perm() {
		t.Fatalf("source file perm mutated: before=%o after=%o", srcInfoBefore.Mode().Perm(), srcInfoAfter.Mode().Perm())
	}
	raw, err := os.ReadFile(srcFile)
	if err != nil || string(raw) != "original" {
		t.Fatalf("unexpected source content: %q err=%v", string(raw), err)
	}
}
