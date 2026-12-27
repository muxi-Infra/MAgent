package arch_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// TestConfigModelDefinitionYAMLTagsStayInSyncWithAIModel 守护 internal/config.ModelDefinition 与 pkg/ai.Model 的 yaml 契约同步，
// 防止因 arch_test 隔离两包而在未来新增或重命名模型字段时产生静默漂移。
func TestConfigModelDefinitionYAMLTagsStayInSyncWithAIModel(t *testing.T) {
	cfgTags := collectYAMLTags(reflect.TypeOf(config.ModelDefinition{}))
	aiTags := collectYAMLTags(reflect.TypeOf(ai.Model{}))

	for tag := range aiTags {
		if !cfgTags[tag] {
			t.Errorf("pkg/ai.Model 含 yaml 字段 %q，但 internal/config.ModelDefinition 缺失对应字段", tag)
		}
	}
	for tag := range cfgTags {
		if !aiTags[tag] {
			t.Errorf("internal/config.ModelDefinition 含多余 yaml 字段 %q，在 pkg/ai.Model 中不存在", tag)
		}
	}
}

func collectYAMLTags(typ reflect.Type) map[string]bool {
	out := make(map[string]bool)
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("yaml")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if strings.Contains(opts, "inline") && f.Type.Kind() == reflect.Struct {
			for k := range collectYAMLTags(f.Type) {
				out[k] = true
			}
			continue
		}
		if name == "" {
			name = strings.ToLower(f.Name)
		}
		out[name] = true
	}
	return out
}
