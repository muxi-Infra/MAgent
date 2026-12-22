package session

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func cloneModel(m *ai.Model) *ai.Model {
	if m == nil {
		return nil
	}
	v := *m
	v.Headers = maps.Clone(m.Headers)
	v.Input = slices.Clone(m.Input)
	v.Cost.Tiers = slices.Clone(m.Cost.Tiers)
	v.ThinkingLevelMap = maps.Clone(m.ThinkingLevelMap)
	for k, p := range v.ThinkingLevelMap {
		if p != nil {
			level := *p
			v.ThinkingLevelMap[k] = &level
		}
	}
	v.SamplingParams = maps.Clone(m.SamplingParams)
	for k, raw := range v.SamplingParams {
		v.SamplingParams[k] = bytes.Clone(raw)
	}
	return &v
}

func cloneDeclarations(tools []ai.Tool) []ai.Tool {
	out := slices.Clone(tools)
	for i := range out {
		out[i].Parameters = bytes.Clone(out[i].Parameters)
	}
	return out
}

func toolNames(tools []Tool) (names []string, err error) {
	defer func() {
		if recover() != nil {
			err = fmt.Errorf("%w: tool declaration panicked", ErrInvalidOptions)
		}
	}()
	seen := make(map[string]bool)
	for _, tool := range tools {
		if tool == nil {
			return nil, fmt.Errorf("%w: nil tool", ErrInvalidOptions)
		}
		name := tool.Declaration().Name
		if name == "" || seen[name] {
			return nil, fmt.Errorf("%w: invalid tool name %q", ErrInvalidOptions, name)
		}
		seen[name] = true
		names = append(names, name)
	}
	return names, nil
}

// SetModel 在空闲时切换模型，首次有效回复前只更新内存。
func (s *Session) SetModel(ctx context.Context, model *ai.Model) error {
	endChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		return err
	}
	defer endChange()
	next, err := s.history.SetModel(ctx, model)
	if err != nil {
		return err
	}
	s.emit(ctx, ModelChanged{Model: next})
	return nil
}

// SetThinkingLevel 在空闲时切换思考级别。
func (s *Session) SetThinkingLevel(ctx context.Context, level ThinkingLevel) error {
	endChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		return err
	}
	defer endChange()
	changed, err := s.history.SetThinkingLevel(ctx, level)
	if err != nil || !changed {
		return err
	}
	s.emit(ctx, ThinkingLevelChanged{Level: s.history.ThinkingLevel()})
	return nil
}

// SetTools 替换内存中的工具集，不追加转录条目。
func (s *Session) SetTools(ctx context.Context, tools []Tool) error {
	endChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		return err
	}
	defer endChange()
	names, err := s.history.SetTools(tools)
	if err != nil {
		return err
	}
	s.emit(ctx, ToolsChanged{Tools: names})
	return nil
}

// ScheduleTools 请求更新会话工具集。
// 会话空闲时立即替换并发射 ToolsChanged 事件；运行中或变更中时记录最新工具集，
// 在下一轮次间隙或运行结束回到空闲态时自动生效。
func (s *Session) ScheduleTools(ctx context.Context, tools []Tool) error {
	if _, err := toolNames(tools); err != nil {
		return err
	}
	startImmediate, err := s.life.ScheduleTools(ctx, tools)
	if err != nil || !startImmediate {
		return err
	}
	current := slices.Clone(tools)
	if current == nil {
		current = []Tool{}
	}
	for {
		names, setErr := s.history.SetTools(current)
		if setErr == nil {
			s.emit(ctx, ToolsChanged{Tools: names})
		}
		next, more := s.life.FinishToolChangeOrTakePending()
		if !more {
			return setErr
		}
		current = next
	}
}

func (s *Session) applyPendingTools(ctx context.Context) {
	tools, ok := s.life.TakePendingTools()
	if !ok {
		return
	}
	names, err := s.history.SetTools(tools)
	if err != nil {
		return
	}
	s.emit(ctx, ToolsChanged{Tools: names})
}
