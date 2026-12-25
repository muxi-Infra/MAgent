package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/agent"
)

// dynamicToolSource 抽象支持按命名空间检索与动态刷新的工具源（如 mcp.Manager）。
type dynamicToolSource interface {
	ServerNames() []string
	ServerTools(server string) ([]agent.Tool, bool)
	ServerReady(server string) bool
	ServerPrefixes(server string) []string
	Probe(ctx context.Context, server string) error
	ProbeAll(ctx context.Context) map[string]error
	Close(ctx context.Context) error
}

// ToolRegistry 维护本地静态工具与可选动态工具源的统一索引。
// 本地静态工具构建后不可变，动态工具源的并发安全性由其自身及内部读写锁保证。
type ToolRegistry struct {
	byName map[string]agent.Tool
	order  []string

	mu      sync.RWMutex
	dynamic dynamicToolSource
}

// localTools 按注册顺序返回本地静态工具列表副本。
func (r *ToolRegistry) localTools() []agent.Tool {
	if r == nil {
		return nil
	}
	out := make([]agent.Tool, 0, len(r.order))
	for _, name := range r.order {
		out = append(out, r.byName[name])
	}
	return out
}

// NewToolRegistry 创建工具注册表，校验非空工具、非空名称与重名冲突，并保留注册顺序。
func NewToolRegistry(tools ...agent.Tool) (*ToolRegistry, error) {
	byName := make(map[string]agent.Tool, len(tools))
	order := make([]string, 0, len(tools))

	for _, t := range tools {
		if t == nil {
			return nil, fmt.Errorf("%w: nil tool", ErrInvalidConfig)
		}
		name := t.Declaration().Name
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%w: empty tool name", ErrInvalidConfig)
		}
		if _, exists := byName[name]; exists {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateTool, name)
		}
		byName[name] = t
		order = append(order, name)
	}

	return &ToolRegistry{
		byName: byName,
		order:  order,
	}, nil
}

func (tr *ToolRegistry) attachDynamicSource(src dynamicToolSource) {
	if tr == nil || src == nil {
		return
	}
	tr.mu.Lock()
	tr.dynamic = src
	tr.mu.Unlock()
}

func (tr *ToolRegistry) dynamicSource() dynamicToolSource {
	if tr == nil {
		return nil
	}
	tr.mu.RLock()
	src := tr.dynamic
	tr.mu.RUnlock()
	return src
}

func (tr *ToolRegistry) hasDynamicSource() bool {
	return tr.dynamicSource() != nil
}

// Close 关闭关联的动态工具源（如 MCP 连接），幂等且支持 nil 接收者。
func (tr *ToolRegistry) Close(ctx context.Context) error {
	src := tr.dynamicSource()
	if src == nil {
		return nil
	}
	return src.Close(ctx)
}

// Get 按名称查找已注册的工具（优先查找本地工具，未命中时回退至动态工具源）。
func (tr *ToolRegistry) Get(name string) (agent.Tool, bool) {
	if tr == nil {
		return nil, false
	}
	if t, ok := tr.byName[name]; ok {
		return t, true
	}
	if src := tr.dynamicSource(); src != nil {
		if t, _, _ := findDynamicTool(src, name); t != nil {
			return t, true
		}
	}
	return nil, false
}

// Select 根据白名单名称选择工具集合。
// 支持 ["*"] 通配全选、"<server>__*" 动态源通配以及按声明顺序筛选并自动去重。
func (tr *ToolRegistry) Select(names []string) ([]agent.Tool, error) {
	if tr == nil {
		return nil, fmt.Errorf("%w: nil tool registry", ErrInvalidConfig)
	}
	if len(names) == 0 {
		return nil, nil
	}

	src := tr.dynamicSource()
	var out []agent.Tool
	seen := make(map[string]struct{}, len(names))
	appendUnique := func(t agent.Tool) {
		if t == nil {
			return
		}
		n := t.Declaration().Name
		if _, dup := seen[n]; dup {
			return
		}
		seen[n] = struct{}{}
		out = append(out, t)
	}

	// ["*"] 表示先按注册顺序全选本地工具，再追加全部动态工具并校验重名冲突。
	if len(names) == 1 && names[0] == "*" {
		out = make([]agent.Tool, 0, len(tr.order))
		for _, name := range tr.order {
			appendUnique(tr.byName[name])
		}
		if src != nil {
			for _, srv := range src.ServerNames() {
				list, _ := src.ServerTools(srv)
				for _, t := range list {
					if t == nil {
						continue
					}
					n := t.Declaration().Name
					if _, dup := seen[n]; dup {
						return nil, fmt.Errorf("%w: %s", ErrDuplicateTool, n)
					}
					seen[n] = struct{}{}
					out = append(out, t)
				}
			}
		}
		return slices.Clip(out), nil
	}

	out = make([]agent.Tool, 0, len(names))
	for _, entry := range names {
		if server, isWildcard := strings.CutSuffix(entry, "__*"); isWildcard {
			if src == nil {
				return nil, fmt.Errorf("%w: %s", ErrUnknownTool, entry)
			}
			list, ok := src.ServerTools(server)
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrUnknownTool, entry)
			}
			for _, t := range list {
				if t == nil {
					continue
				}
				n := t.Declaration().Name
				if _, isLocal := tr.byName[n]; isLocal {
					return nil, fmt.Errorf("%w: %s", ErrDuplicateTool, n)
				}
				appendUnique(t)
			}
			continue
		}

		if local, ok := tr.byName[entry]; ok {
			appendUnique(local)
			continue
		}

		if src != nil {
			if matched, server, known := findDynamicTool(src, entry); matched != nil {
				appendUnique(matched)
				continue
			} else if known && !src.ServerReady(server) {
				// 可选动态源尚未就绪时跳过，待就绪回调时再热刷新。
				continue
			}
		}
		return nil, fmt.Errorf("%w: %s", ErrUnknownTool, entry)
	}
	return slices.Clip(out), nil
}

func findDynamicTool(src dynamicToolSource, name string) (tool agent.Tool, server string, serverKnown bool) {
	server, _, hasSep := strings.Cut(name, "__")
	if !hasSep || server == "" {
		return nil, "", false
	}
	list, ok := src.ServerTools(server)
	if !ok {
		return nil, server, false
	}
	for _, t := range list {
		if t != nil && t.Declaration().Name == name {
			return t, server, true
		}
	}
	return nil, server, true
}

// usesDynamicServer 判断给定工具白名单是否引用了指定动态源（含 "*" 与动态源前缀）。
func (tr *ToolRegistry) usesDynamicServer(names []string, serverName string) bool {
	src := tr.dynamicSource()
	if src == nil {
		return false
	}
	if len(names) == 1 && names[0] == "*" {
		return true
	}
	prefixes := src.ServerPrefixes(serverName)
	for _, n := range names {
		for _, prefix := range prefixes {
			if n == prefix+"*" || strings.HasPrefix(n, prefix) {
				return true
			}
		}
	}
	return false
}
