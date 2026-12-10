package runtime

import (
	"context"
	"io/fs"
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

// NewSkillRegistryFromFS 从 fs.FS 构建 SkillRegistry（暂未实现，保留 Schema 签名）。
func NewSkillRegistryFromFS(fsys fs.FS, baseDir string) SkillRegistry {
	return nil
}

// NewMemorySkillRegistry 从内存技能列表构建 SkillRegistry（暂未实现，保留 Schema 签名）。
func NewMemorySkillRegistry(skills ...Skill) SkillRegistry {
	return nil
}
