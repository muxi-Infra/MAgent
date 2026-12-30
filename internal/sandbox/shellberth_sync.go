package sandbox

import (
	"bytes"
	"context"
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
)

// SyncAppSkills 将业务线的公共与私有 Skill 目录覆盖同步至 ShellBerth 应用 S3 桶的 <sandbox_app_id>/official/ 前缀。
// 同步顺序：先计算本地集合内容指纹，与上次成功同步一致时直接跳过 S3 读写；
// 否则先上传全部目标文件，确认无误后再删除过期对象，并始终保留根目录标记防止空目录被删空。
func (p *ShellBerthProvider) SyncAppSkills(ctx context.Context, appID string, sourceDirs []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sbApp, err := p.EnsureApp(ctx, appID)
	if err != nil {
		return err
	}

	desired, err := collectSkillSyncFiles(sourceDirs)
	if err != nil {
		return err
	}
	if p.s3Client == nil {
		if len(desired) == 0 {
			return nil
		}
		return errors.New("sandbox: sandbox.shellBerth.appsS3 must be configured to sync skills to /official")
	}

	sortedRel := make([]string, 0, len(desired))
	for rel := range desired {
		sortedRel = append(sortedRel, rel)
	}
	slices.Sort(sortedRel)

	// 读取本地文件并计算确定性内容指纹，非 Skill 变更（如定时模型同步、改 Prompt）命中指纹后跳过无意义 S3 重传。
	contents := make(map[string][]byte, len(sortedRel))
	hasher := sha256.New()
	for _, rel := range sortedRel {
		raw, err := os.ReadFile(desired[rel])
		if err != nil {
			return fmt.Errorf("sandbox: read local skill file %q: %w", rel, err)
		}
		contents[rel] = raw
		_, _ = hasher.Write([]byte(rel))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write([]byte(strconv.Itoa(len(raw))))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write(raw)
		_, _ = hasher.Write([]byte{0})
	}
	digest := hex.EncodeToString(hasher.Sum(nil))

	p.syncMu.Lock()
	unchanged := p.lastSyncDigest != nil && p.lastSyncDigest[sbApp.SandboxAppID] == digest
	p.syncMu.Unlock()
	if unchanged {
		return nil
	}

	prefix := p.officialS3Prefix(sbApp.SandboxAppID)
	existing, err := p.listAllS3Keys(ctx, prefix)
	if err != nil {
		return fmt.Errorf("sandbox: list existing official skills for %q: %w", appID, err)
	}

	// 先上传全部期望文件，确保任一上传失败时不会提前删掉在线可用旧文件。
	desiredKeys := make(map[string]struct{}, len(desired)+1)
	desiredKeys[prefix] = struct{}{}

	for _, rel := range sortedRel {
		fullKey := prefix + rel
		desiredKeys[fullKey] = struct{}{}
		raw := contents[rel]
		if err := p.s3Client.PutObject(ctx, fullKey, bytes.NewReader(raw), int64(len(raw))); err != nil {
			return fmt.Errorf("sandbox: upload official skill %q: %w", fullKey, err)
		}
	}

	// 清理已下架的过期文件；始终保留 official/ 根目录标记对象避免 rclone 卸载目录导致会话 503。
	rootNoSlash := strings.TrimSuffix(prefix, "/")
	var stale []string
	for _, key := range existing {
		if key == prefix || key == rootNoSlash {
			continue
		}
		if _, keep := desiredKeys[key]; !keep {
			stale = append(stale, key)
		}
	}
	if len(stale) > 0 {
		if err := p.s3Client.DeleteKeys(ctx, stale); err != nil {
			return fmt.Errorf("sandbox: delete stale official skills for %q: %w", appID, err)
		}
	}

	p.syncMu.Lock()
	if p.lastSyncDigest == nil {
		p.lastSyncDigest = make(map[string]string)
	}
	p.lastSyncDigest[sbApp.SandboxAppID] = digest
	p.syncMu.Unlock()
	return nil
}

// officialS3Prefix 始终对齐 ShellBerth 应用桶的 <sandbox_app_id>/official/ 布局，
// 与容器内挂载路径 officialDir（可按需自定义）相互解耦。
func (p *ShellBerthProvider) officialS3Prefix(sandboxAppID string) string {
	parts := make([]string, 0, 3)
	if p.s3Prefix != "" {
		parts = append(parts, p.s3Prefix)
	}
	parts = append(parts, sandboxAppID, "official")
	return strings.Join(parts, "/") + "/"
}

func (p *ShellBerthProvider) listAllS3Keys(ctx context.Context, prefix string) ([]string, error) {
	var all []string
	token := ""
	for {
		page, err := p.s3Client.ListKeysPage(ctx, prefix, token, 1000)
		if err != nil {
			return nil, err
		}
		all = append(all, page.Keys...)
		if !page.IsTruncated || page.NextContinuationToken == "" {
			return all, nil
		}
		token = page.NextContinuationToken
	}
}

// collectSkillSyncFiles 遍历多个本地 Skill 源目录，收集“相对 POSIX 路径 -> 本地文件绝对路径”映射，
// 拒绝符号链接并拦截跨源目录同名文件路径冲突。
func collectSkillSyncFiles(sourceDirs []string) (map[string]string, error) {
	files := make(map[string]string)
	for _, dir := range sourceDirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		absDir, err := filepath.Abs(dir)
		if err != nil {
			return nil, fmt.Errorf("sandbox: resolve skill dir %q: %w", dir, err)
		}
		info, err := os.Lstat(absDir)
		if err != nil {
			return nil, fmt.Errorf("sandbox: stat skill dir %q: %w", dir, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, fmt.Errorf("sandbox: skill source %q must be a real directory", dir)
		}
		err = filepath.WalkDir(absDir, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.Type()&os.ModeSymlink != 0 {
				return fmt.Errorf("sandbox: symlink %q is not allowed in skill sync", p)
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(absDir, p)
			if err != nil {
				return err
			}
			posixRel := filepath.ToSlash(rel)
			if posixRel == "." || strings.HasPrefix(posixRel, "../") || strings.Contains(posixRel, "/../") {
				return fmt.Errorf("sandbox: invalid relative skill path %q", posixRel)
			}
			if _, dup := files[posixRel]; dup {
				return fmt.Errorf("sandbox: duplicate skill file %q across sync sources", posixRel)
			}
			files[posixRel] = p
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return files, nil
}
