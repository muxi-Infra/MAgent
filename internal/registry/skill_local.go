package registry

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

const (
	skillSourceNacos = "nacos"
	skillSourceLocal = "local"
)

// resolveLocalSkillRoot 校验平台 localRootDir 与业务相对目录 relDir，
// 强制拒绝绝对路径、".." 路径穿越及任意层级的符号链接，返回规范化绝对路径。
func resolveLocalSkillRoot(rootDir, relDir string) (string, error) {
	rawRoot := strings.TrimSpace(rootDir)
	if rawRoot == "" {
		return "", fmt.Errorf("%w: skills.localRootDir must be configured to use skillSources with from: local", ErrConfigValidation)
	}
	if strings.IndexFunc(rawRoot, unicode.IsControl) >= 0 {
		return "", fmt.Errorf("%w: invalid skills.localRootDir", ErrConfigValidation)
	}
	absRoot, err := filepath.Abs(rawRoot)
	if err != nil {
		return "", fmt.Errorf("%w: resolve skills.localRootDir: %v", ErrConfigValidation, err)
	}
	rootInfo, err := os.Lstat(absRoot)
	if err != nil {
		return "", fmt.Errorf("%w: skills.localRootDir %q is not accessible: %v", ErrConfigValidation, rawRoot, err)
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: skills.localRootDir %q must not be a symlink", ErrConfigValidation, rawRoot)
	}
	if !rootInfo.IsDir() {
		return "", fmt.Errorf("%w: skills.localRootDir %q must be a directory", ErrConfigValidation, rawRoot)
	}

	rawRel := strings.TrimSpace(relDir)
	if rawRel == "" || rawRel == "." {
		return absRoot, nil
	}
	if strings.IndexFunc(rawRel, unicode.IsControl) >= 0 || strings.Contains(rawRel, "\\") {
		return "", fmt.Errorf("%w: invalid local skill dir %q", ErrConfigValidation, relDir)
	}
	if filepath.IsAbs(rawRel) || strings.HasPrefix(rawRel, "/") {
		return "", fmt.Errorf("%w: local skill dir %q must be a relative path", ErrConfigValidation, relDir)
	}

	// 拒绝任何显式 ".." 段，防止经由中间目录回跳或穿透。
	segments := strings.Split(rawRel, "/")
	cleanSegments := make([]string, 0, len(segments))
	for _, seg := range segments {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", fmt.Errorf("%w: local skill dir %q must not contain '..'", ErrConfigValidation, relDir)
		}
		cleanSegments = append(cleanSegments, seg)
	}
	if len(cleanSegments) == 0 {
		return absRoot, nil
	}

	// 逐级 Lstat 校验，拦截中间目录符号链接逃逸。
	cur := absRoot
	for _, seg := range cleanSegments {
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if err != nil {
			return "", fmt.Errorf("%w: local skill dir %q is not accessible: %v", ErrConfigValidation, relDir, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: local skill dir %q must not traverse symlink %q", ErrConfigValidation, relDir, seg)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%w: local skill dir %q is not a directory", ErrConfigValidation, relDir)
		}
	}

	relCheck, err := filepath.Rel(absRoot, cur)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: local skill dir %q escapes skills.localRootDir", ErrConfigValidation, relDir)
	}
	return cur, nil
}

// resolveLocalSkillDir 在已校验的 sourceDir 下定位单个技能目录 <sourceDir>/<skillName>。
// 目录不存在时返回 ErrNotFound（便于多源匹配回退），存在但非法（符号链接/缺 SKILL.md）时返回 ErrConfigValidation。
func resolveLocalSkillDir(sourceDir, skillName string) (string, error) {
	if !validSkillDirName(skillName) {
		return "", fmt.Errorf("%w: invalid skill name %q", ErrConfigValidation, skillName)
	}
	skillDir := filepath.Join(sourceDir, skillName)
	info, err := os.Lstat(skillDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("%w: stat local skill %q: %v", ErrConfigValidation, skillName, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: local skill %q must not be a symlink", ErrConfigValidation, skillName)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: local skill %q must be a directory", ErrConfigValidation, skillName)
	}

	skillMD := filepath.Join(skillDir, "SKILL.md")
	mdInfo, err := os.Lstat(skillMD)
	if err != nil {
		return "", fmt.Errorf("%w: local skill %q missing SKILL.md: %v", ErrConfigValidation, skillName, err)
	}
	if mdInfo.Mode()&os.ModeSymlink != 0 || !mdInfo.Mode().IsRegular() {
		return "", fmt.Errorf("%w: local skill %q SKILL.md must be a regular file", ErrConfigValidation, skillName)
	}
	return skillDir, nil
}

// hashLocalSkillDir 递归计算本地技能目录的确定性内容 SHA-256 摘要（忽略空目录与 mtime），
// 并在遍历过程中拒绝任意符号链接。
func hashLocalSkillDir(skillDir string) (string, error) {
	rootInfo, err := os.Lstat(skillDir)
	if err != nil {
		return "", fmt.Errorf("%w: stat local skill dir: %v", ErrConfigValidation, err)
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return "", fmt.Errorf("%w: local skill dir must be a non-symlink directory", ErrConfigValidation)
	}

	files := make(map[string]string)
	err = filepath.WalkDir(skillDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q is not allowed in local skill directory", ErrConfigValidation, p)
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%w: non-regular file %q is not allowed in local skill directory", ErrConfigValidation, p)
		}
		rel, err := filepath.Rel(skillDir, p)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = p
		return nil
	})
	if err != nil {
		return "", err
	}

	sortedRel := make([]string, 0, len(files))
	for rel := range files {
		sortedRel = append(sortedRel, rel)
	}
	slices.Sort(sortedRel)

	hasher := sha256.New()
	for _, rel := range sortedRel {
		raw, err := os.ReadFile(files[rel])
		if err != nil {
			return "", fmt.Errorf("registry: read local skill file %q: %w", rel, err)
		}
		_, _ = hasher.Write([]byte(rel))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write([]byte(strconv.Itoa(len(raw))))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write(raw)
		_, _ = hasher.Write([]byte{0})
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// copyTreeReadOnly 以纯文件拷贝构建只读技能子树（禁止硬链接），
// 确保后续视图 chmod 0444/0555 与删除视图绝不影响用户挂载源目录。
func copyTreeReadOnly(srcRoot, dstRoot string) error {
	rootInfo, err := os.Lstat(srcRoot)
	if err != nil {
		return err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return fmt.Errorf("%w: local skill source %q must be a non-symlink directory", ErrConfigValidation, srcRoot)
	}
	return filepath.WalkDir(srcRoot, func(srcPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink not allowed in local skill %q", ErrConfigValidation, srcPath)
		}
		rel, err := filepath.Rel(srcRoot, srcPath)
		if err != nil {
			return err
		}
		dstPath := dstRoot
		if rel != "." {
			dstPath = filepath.Join(dstRoot, rel)
		}
		if d.IsDir() {
			return os.MkdirAll(dstPath, 0o755)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%w: non-regular file not allowed in local skill %q", ErrConfigValidation, srcPath)
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return err
		}
		return copyFileReadOnly(srcPath, dstPath)
	})
}
