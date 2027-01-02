package runtime

import (
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.yaml.in/yaml/v4"
)

// ParseAgentProfile 解析单个 *.yaml / *.yml 格式的 AgentProfile。
// 当配置文件未显式指定 name 时，回退使用 defaultName；并校验审批策略及提示词引用合法性。
func ParseAgentProfile(ext string, raw []byte, defaultName string) (AgentProfile, error) {
	normalizedExt := strings.ToLower(strings.TrimSpace(ext))
	if normalizedExt != ".yaml" && normalizedExt != ".yml" {
		return AgentProfile{}, fmt.Errorf("%w: unsupported profile extension %q", ErrInvalidConfig, ext)
	}

	profile, err := parseAgentProfileYAML(raw, defaultName)
	if err != nil {
		return AgentProfile{}, err
	}
	if profile.SystemPromptFile != "" {
		if _, err := resolveProfileRelativePath(".", profile.SystemPromptFile); err != nil {
			return AgentProfile{}, err
		}
	}
	return profile, nil
}

func parseAgentProfileYAML(raw []byte, defaultName string) (AgentProfile, error) {
	var profile AgentProfile
	if err := yaml.Unmarshal(raw, &profile); err != nil {
		return AgentProfile{}, fmt.Errorf("%w: invalid yaml profile: %v", ErrInvalidConfig, err)
	}

	profile.Name = strings.TrimSpace(profile.Name)
	if profile.Name == "" {
		profile.Name = strings.TrimSpace(defaultName)
	}
	if profile.Name == "" {
		return AgentProfile{}, fmt.Errorf("%w: missing profile name", ErrInvalidConfig)
	}

	profile.SystemPrompt = strings.TrimSpace(profile.SystemPrompt)
	profile.SystemPromptFile = strings.TrimSpace(profile.SystemPromptFile)
	if profile.SystemPrompt != "" && profile.SystemPromptFile != "" {
		return AgentProfile{}, fmt.Errorf("%w: systemPrompt and systemPromptFile cannot both be set", ErrInvalidConfig)
	}

	if profile.Approval != nil {
		if err := profile.Approval.Validate(); err != nil {
			return AgentProfile{}, err
		}
	}
	if profile.MaxTurns < 0 || profile.MaxToolCalls < 0 {
		return AgentProfile{}, fmt.Errorf("%w: negative profile limit", ErrInvalidConfig)
	}
	if profile.MaxRepeatedToolCalls == 1 {
		return AgentProfile{}, fmt.Errorf("%w: maxRepeatedToolCalls must not be 1", ErrInvalidConfig)
	}
	if !ai.ValidCacheRetention(profile.CacheRetention) {
		return AgentProfile{}, fmt.Errorf("%w: invalid cacheRetention %q", ErrInvalidConfig, profile.CacheRetention)
	}
	return profile, nil
}

// resolveProfileRelativePath 校验并将外部提示词引用解析为 fs.FS 相对路径，防止绝对路径或目录穿越。
func resolveProfileRelativePath(baseDir, ref string) (string, error) {
	normalized := strings.ReplaceAll(strings.TrimSpace(ref), "\\", "/")
	if normalized == "" || strings.HasPrefix(normalized, "/") || path.IsAbs(normalized) {
		return "", fmt.Errorf("%w: systemPromptFile must be a relative path: %q", ErrInvalidConfig, ref)
	}

	cleaned := path.Clean(normalized)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: systemPromptFile escapes profile directory: %q", ErrInvalidConfig, ref)
	}

	if baseDir == "" || baseDir == "." {
		return cleaned, nil
	}
	return path.Join(baseDir, cleaned), nil
}

// LoadProfilesFromFS 从 fs.FS 的指定目录加载全部 *.yaml / *.yml Profile 文件。
// 按文件名字典序稳定返回，解析外部 systemPromptFile 并校验同目录内的重名冲突。
func LoadProfilesFromFS(fsys fs.FS, baseDir string) ([]AgentProfile, error) {
	if fsys == nil {
		return nil, fmt.Errorf("%w: nil profile filesystem", ErrInvalidConfig)
	}

	base := cleanFSBaseDir(baseDir)
	entries, err := fs.ReadDir(fsys, base)
	if err != nil {
		return nil, fmt.Errorf("runtime: read profile dir %q: %w", baseDir, err)
	}

	var profiles []AgentProfile
	seen := make(map[string]struct{})

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		ext := strings.ToLower(path.Ext(name))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}

		filePath := name
		if base != "." {
			filePath = path.Join(base, name)
		}
		raw, err := fs.ReadFile(fsys, filePath)
		if err != nil {
			return nil, fmt.Errorf("runtime: read profile %q: %w", filePath, err)
		}

		defaultName := strings.TrimSuffix(name, path.Ext(name))
		profile, err := parseAgentProfileYAML(raw, defaultName)
		if err != nil {
			return nil, fmt.Errorf("runtime: parse profile %q: %w", filePath, err)
		}

		if profile.SystemPromptFile != "" {
			promptPath, err := resolveProfileRelativePath(base, profile.SystemPromptFile)
			if err != nil {
				return nil, fmt.Errorf("runtime: parse profile %q: %w", filePath, err)
			}
			promptBytes, err := fs.ReadFile(fsys, promptPath)
			if err != nil {
				return nil, fmt.Errorf("runtime: read systemPromptFile %q for profile %q: %w", promptPath, profile.Name, err)
			}
			profile.SystemPrompt = strings.TrimSpace(string(promptBytes))
		}

		if _, dup := seen[profile.Name]; dup {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateProfile, profile.Name)
		}
		seen[profile.Name] = struct{}{}
		profiles = append(profiles, profile)
	}

	return profiles, nil
}

// LoadProfilesFromDir 从本地磁盘目录加载全部 *.yaml / *.yml Profile 文件。
func LoadProfilesFromDir(dir string) ([]AgentProfile, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: empty profile dir", ErrInvalidConfig)
	}
	return LoadProfilesFromFS(os.DirFS(dir), ".")
}
