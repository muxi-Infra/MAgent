package session

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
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

// beginChange 在锁内占用空闲状态，声明读取、写入与通知均在锁外完成。
func (s *Session) beginChange(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.beginChangeLocked(ctx)
}

func (s *Session) beginChangeLocked(ctx context.Context) error {
	if err := s.idleError(ctx); err != nil {
		return err
	}
	s.changing = make(chan struct{})
	return nil
}

func (s *Session) endChange() {
	s.mu.Lock()
	close(s.changing)
	s.changing = nil
	s.mu.Unlock()
}

// SetModel 在空闲时切换模型，首次有效回复前只更新内存。
func (s *Session) SetModel(ctx context.Context, model *ai.Model) error {
	if err := s.beginChange(ctx); err != nil {
		return err
	}
	defer s.endChange()
	if model == nil {
		return fmt.Errorf("%w: nil model", ErrInvalidOptions)
	}
	next := cloneModel(model)
	if s.hasCommittedAssistant {
		if err := s.appendEntry(ctx, &store.ModelChangeEntry{Provider: next.Provider, ModelID: next.ID, Snapshot: cloneModel(next)}); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.model = next
	s.mu.Unlock()
	s.emit(ctx, ModelChanged{Model: cloneModel(next)})
	return nil
}

// SetThinkingLevel 在空闲时切换思考级别。
func (s *Session) SetThinkingLevel(ctx context.Context, level ThinkingLevel) error {
	if err := s.beginChange(ctx); err != nil {
		return err
	}
	defer s.endChange()
	if level == "" {
		level = ai.ThinkingOff
	}
	if level == s.thinkingLevel {
		return nil
	}
	if s.hasCommittedAssistant {
		if err := s.appendEntry(ctx, &store.ThinkingLevelChangeEntry{Level: level}); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.thinkingLevel = level
	s.mu.Unlock()
	s.emit(ctx, ThinkingLevelChanged{Level: level})
	return nil
}

// SetTools 替换内存中的工具集，不追加转录条目。
func (s *Session) SetTools(ctx context.Context, tools []Tool) error {
	if err := s.beginChange(ctx); err != nil {
		return err
	}
	defer s.endChange()
	names, err := toolNames(tools)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.tools, s.state.Tools = slices.Clone(tools), names
	s.mu.Unlock()
	s.emit(ctx, ToolsChanged{Tools: slices.Clone(names)})
	return nil
}
