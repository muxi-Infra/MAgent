package runtime

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"sync"

	"go.yaml.in/yaml/v4"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
)

// SkillMeta 仅包含技能元数据，用于启动期校验与轻量索引注入。
type SkillMeta struct {
	Name        string
	Description string
}

// Skill 为完整技能定义（按需加载正文）。
type Skill struct {
	SkillMeta
	Content string
}

// SkillRegistry 抽象技能存储来源（本地目录、embed.FS、内存、数据库等）。
type SkillRegistry interface {
	List(ctx context.Context) ([]SkillMeta, error)
	Get(ctx context.Context, name string) (Skill, error)
}

type memorySkillRegistry struct {
	order  []string
	byName map[string]Skill
}

// NewMemorySkillRegistry 从内存技能列表构建 SkillRegistry。
// 保留传入顺序；若存在同名技能，后者覆盖内容并保持原位顺序。
func NewMemorySkillRegistry(skills ...Skill) SkillRegistry {
	reg := &memorySkillRegistry{
		order:  make([]string, 0, len(skills)),
		byName: make(map[string]Skill, len(skills)),
	}
	for _, s := range skills {
		if strings.TrimSpace(s.Name) == "" {
			continue
		}
		if _, exists := reg.byName[s.Name]; !exists {
			reg.order = append(reg.order, s.Name)
		}
		reg.byName[s.Name] = s
	}
	return reg
}

func (r *memorySkillRegistry) List(ctx context.Context) ([]SkillMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(r.order) == 0 {
		return nil, nil
	}
	out := make([]SkillMeta, 0, len(r.order))
	for _, name := range r.order {
		out = append(out, r.byName[name].SkillMeta)
	}
	return out, nil
}

func (r *memorySkillRegistry) Get(ctx context.Context, name string) (Skill, error) {
	if err := ctx.Err(); err != nil {
		return Skill{}, err
	}
	s, ok := r.byName[name]
	if !ok {
		return Skill{}, fmt.Errorf("%w: %s", ErrUnknownSkill, name)
	}
	return s, nil
}

type fsSkillEntry struct {
	meta SkillMeta
	path string
}

type fsSkillRegistry struct {
	fsys    fs.FS
	baseDir string

	once    sync.Once
	entries []fsSkillEntry
	byName  map[string]fsSkillEntry
	initErr error
}

// NewSkillRegistryFromFS 从 fs.FS 构建 SkillRegistry。
// 兼容 os.DirFS 与 embed.FS，List 仅扫描元数据索引，Get 按需加载完整正文。
func NewSkillRegistryFromFS(fsys fs.FS, baseDir string) SkillRegistry {
	return &fsSkillRegistry{
		fsys:    fsys,
		baseDir: cleanFSBaseDir(baseDir),
	}
}

func cleanFSBaseDir(baseDir string) string {
	if baseDir == "" || baseDir == "." {
		return "."
	}
	cleaned := strings.TrimPrefix(path.Clean(baseDir), "/")
	if cleaned == "" || cleaned == "." {
		return "."
	}
	return cleaned
}

func (r *fsSkillRegistry) ensureIndexed() error {
	r.once.Do(func() {
		if r.fsys == nil {
			r.initErr = fmt.Errorf("%w: nil skill filesystem", ErrInvalidConfig)
			return
		}

		byName := make(map[string]fsSkillEntry)
		var entries []fsSkillEntry

		// fs.WalkDir 按字典序遍历，天然保证元数据列表顺序确定。
		err := fs.WalkDir(r.fsys, r.baseDir, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				return nil
			}

			defaultName, ok := matchSkillFile(r.baseDir, p)
			if !ok {
				return nil
			}

			meta, err := readSkillMetaFromFS(r.fsys, p, defaultName)
			if err != nil {
				return err
			}
			if _, exists := byName[meta.Name]; exists {
				return fmt.Errorf("%w: duplicate skill %q", ErrInvalidConfig, meta.Name)
			}

			entry := fsSkillEntry{meta: meta, path: p}
			byName[meta.Name] = entry
			entries = append(entries, entry)
			return nil
		})
		if err != nil {
			r.initErr = err
			return
		}

		r.entries = entries
		r.byName = byName
	})
	return r.initErr
}

// matchSkillFile 识别 <dir>/SKILL.md 或 baseDir 根目录下的独立 *.md 技能文件，
// 避免误将技能内部的 references/*.md 等辅助文档索引为独立技能。
func matchSkillFile(baseDir, filePath string) (defaultName string, ok bool) {
	base := path.Base(filePath)
	dir := path.Dir(filePath)

	if base == "SKILL.md" {
		if dir == "." || dir == baseDir {
			return "", true
		}
		return path.Base(dir), true
	}

	if dir == baseDir && strings.HasSuffix(base, ".md") {
		return strings.TrimSuffix(base, ".md"), true
	}
	return "", false
}

func (r *fsSkillRegistry) List(ctx context.Context) ([]SkillMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.ensureIndexed(); err != nil {
		return nil, err
	}
	if len(r.entries) == 0 {
		return nil, nil
	}
	out := make([]SkillMeta, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e.meta)
	}
	return out, nil
}

func (r *fsSkillRegistry) Get(ctx context.Context, name string) (Skill, error) {
	if err := ctx.Err(); err != nil {
		return Skill{}, err
	}
	if err := r.ensureIndexed(); err != nil {
		return Skill{}, err
	}
	entry, ok := r.byName[name]
	if !ok {
		return Skill{}, fmt.Errorf("%w: %s", ErrUnknownSkill, name)
	}

	raw, err := fs.ReadFile(r.fsys, entry.path)
	if err != nil {
		return Skill{}, fmt.Errorf("runtime: read skill %q: %w", name, err)
	}

	_, body, err := parseSkillDocument(raw, entry.meta.Name)
	if err != nil {
		return Skill{}, err
	}
	return Skill{
		SkillMeta: entry.meta,
		Content:   body,
	}, nil
}

type skillFrontmatter struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
}

// readSkillMetaFromFS 仅流式读取文件头部的 YAML frontmatter，不把完整正文加载到内存。
func readSkillMetaFromFS(fsys fs.FS, filePath, defaultName string) (SkillMeta, error) {
	f, err := fsys.Open(filePath)
	if err != nil {
		return SkillMeta{}, fmt.Errorf("runtime: open skill %q: %w", filePath, err)
	}
	defer func() { _ = f.Close() }()

	fmBytes, _, hasFM, err := readFrontmatter(f)
	if err != nil {
		return SkillMeta{}, fmt.Errorf("runtime: parse skill %q: %w", filePath, err)
	}

	return buildSkillMeta(fmBytes, hasFM, defaultName, filePath)
}

// readFrontmatter 统一流式解析头部 YAML frontmatter，并返回剩余正文的读取器。
func readFrontmatter(r io.Reader) (fm []byte, bodyReader io.Reader, hasFM bool, err error) {
	reader := bufio.NewReader(r)
	firstLine, err := reader.ReadString('\n')
	if err != nil && err != io.EOF {
		return nil, nil, false, err
	}
	if strings.TrimSpace(firstLine) != "---" {
		return nil, io.MultiReader(strings.NewReader(firstLine), reader), false, nil
	}

	var buf bytes.Buffer
	for {
		line, lineErr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed == "---" || trimmed == "..." {
			return buf.Bytes(), reader, true, nil
		}
		buf.WriteString(line)
		if lineErr == io.EOF {
			return nil, nil, false, fmt.Errorf("%w: unclosed skill frontmatter", ErrInvalidConfig)
		}
		if lineErr != nil {
			return nil, nil, false, lineErr
		}
	}
}

func parseSkillDocument(raw []byte, defaultName string) (SkillMeta, string, error) {
	fmBytes, bodyReader, hasFM, err := readFrontmatter(bytes.NewReader(raw))
	if err != nil {
		return SkillMeta{}, "", err
	}
	bodyBytes, err := io.ReadAll(bodyReader)
	if err != nil {
		return SkillMeta{}, "", err
	}
	meta, err := buildSkillMeta(fmBytes, hasFM, defaultName, "")
	if err != nil {
		return SkillMeta{}, "", err
	}
	return meta, strings.TrimSpace(string(bodyBytes)), nil
}

func buildSkillMeta(fmBytes []byte, hasFM bool, defaultName, filePath string) (SkillMeta, error) {
	var fm skillFrontmatter
	if hasFM && len(bytes.TrimSpace(fmBytes)) > 0 {
		if err := yaml.Unmarshal(fmBytes, &fm); err != nil {
			return SkillMeta{}, fmt.Errorf("%w: invalid skill frontmatter (%s): %v", ErrInvalidConfig, filePath, err)
		}
	}

	name := strings.TrimSpace(fm.Name)
	if name == "" {
		name = strings.TrimSpace(defaultName)
	}
	if name == "" {
		return SkillMeta{}, fmt.Errorf("%w: missing skill name (%s)", ErrInvalidConfig, filePath)
	}

	return SkillMeta{
		Name:        name,
		Description: strings.TrimSpace(fm.Description),
	}, nil
}

// FormatSkillIndex 将轻量技能元数据索引格式化为系统提示词目录，配合 load_skill 工具实现渐进式加载。
func FormatSkillIndex(metas []SkillMeta) string {
	if len(metas) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("Available skills (metadata only; call the load_skill tool to read full instructions when a task matches):\n")
	for _, m := range metas {
		if m.Description != "" {
			fmt.Fprintf(&sb, "- %s: %s\n", m.Name, m.Description)
		} else {
			fmt.Fprintf(&sb, "- %s\n", m.Name)
		}
	}
	return strings.TrimSpace(sb.String())
}

// NewLoadSkillTool 基于 SkillRegistry 构造内置 load_skill 工具，支持白名单限制。
func NewLoadSkillTool(reg SkillRegistry, allowedSkills ...string) agent.Tool {
	return newLoadSkillToolWithBaseDir(reg, "", allowedSkills...)
}

func newLoadSkillToolWithBaseDir(reg SkillRegistry, skillBaseDir string, allowedSkills ...string) agent.Tool {
	if reg == nil {
		return tools.NewLoadSkillTool(nil, allowedSkills...)
	}
	baseDir := strings.TrimRight(strings.TrimSpace(skillBaseDir), "/")
	return tools.NewLoadSkillTool(func(ctx context.Context, name string) (string, error) {
		sk, err := reg.Get(ctx, name)
		if err != nil {
			return "", err
		}
		if baseDir != "" {
			// 运行时动态注入当前沙箱内的真实技能目录，避免业务 SKILL.md 写死底层挂载点名称。
			return fmt.Sprintf("Base directory in sandbox: %s/%s\n\n%s", baseDir, name, sk.Content), nil
		}
		return sk.Content, nil
	}, allowedSkills...)
}

// PrepareSkills 从 SkillRegistry 校验并筛选指定技能的轻量元数据，
// 返回格式化后的技能目录提示词与内置 load_skill 工具，实现开箱即用的渐进式加载。
func PrepareSkills(ctx context.Context, reg SkillRegistry, skillNames []string) (indexPrompt string, metas []SkillMeta, loadTool agent.Tool, err error) {
	return prepareSkillsWithBaseDir(ctx, reg, skillNames, "")
}

func prepareSkillsWithBaseDir(ctx context.Context, reg SkillRegistry, skillNames []string, skillBaseDir string) (indexPrompt string, metas []SkillMeta, loadTool agent.Tool, err error) {
	if len(skillNames) == 0 {
		return "", nil, nil, nil
	}
	if reg == nil {
		return "", nil, nil, fmt.Errorf("%w: nil skill registry", ErrInvalidConfig)
	}

	allMetas, err := reg.List(ctx)
	if err != nil {
		return "", nil, nil, err
	}
	byName := make(map[string]SkillMeta, len(allMetas))
	for _, m := range allMetas {
		byName[m.Name] = m
	}

	metas = make([]SkillMeta, 0, len(skillNames))
	seen := make(map[string]struct{}, len(skillNames))
	for _, name := range skillNames {
		if _, dup := seen[name]; dup {
			continue
		}
		m, ok := byName[name]
		if !ok {
			return "", nil, nil, fmt.Errorf("%w: %s", ErrUnknownSkill, name)
		}
		seen[name] = struct{}{}
		metas = append(metas, m)
	}

	return FormatSkillIndex(metas), metas, newLoadSkillToolWithBaseDir(reg, skillBaseDir, skillNames...), nil
}

type compositeSkillRegistry struct {
	registries []SkillRegistry
}

// NewCompositeSkillRegistry 组合多个 SkillRegistry（如平台公共技能与业务私有技能），
// 并在 List 与 Get 时严格校验并拦截跨源重名冲突。
func NewCompositeSkillRegistry(registries ...SkillRegistry) SkillRegistry {
	filtered := make([]SkillRegistry, 0, len(registries))
	for _, reg := range registries {
		if reg != nil {
			filtered = append(filtered, reg)
		}
	}
	return &compositeSkillRegistry{registries: filtered}
}

func (c *compositeSkillRegistry) List(ctx context.Context) ([]SkillMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var all []SkillMeta
	for _, reg := range c.registries {
		metas, err := reg.List(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range metas {
			if _, dup := seen[m.Name]; dup {
				return nil, fmt.Errorf("%w: duplicate skill %q across registries", ErrInvalidConfig, m.Name)
			}
			seen[m.Name] = struct{}{}
			all = append(all, m)
		}
	}
	return all, nil
}

func (c *compositeSkillRegistry) Get(ctx context.Context, name string) (Skill, error) {
	if err := ctx.Err(); err != nil {
		return Skill{}, err
	}
	var found *Skill
	for _, reg := range c.registries {
		metas, err := reg.List(ctx)
		if err != nil {
			return Skill{}, err
		}
		hasName := false
		for _, m := range metas {
			if m.Name == name {
				hasName = true
				break
			}
		}
		if !hasName {
			continue
		}
		if found != nil {
			return Skill{}, fmt.Errorf("%w: duplicate skill %q across registries", ErrInvalidConfig, name)
		}
		sk, err := reg.Get(ctx, name)
		if err != nil {
			return Skill{}, err
		}
		found = &sk
	}
	if found == nil {
		return Skill{}, fmt.Errorf("%w: %s", ErrUnknownSkill, name)
	}
	return *found, nil
}
