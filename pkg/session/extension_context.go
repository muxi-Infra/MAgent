package session

import (
	"context"
	"log/slog"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// extensionContext 只暴露扩展契约中的能力，回调不能直接等待当前运行结束。
type extensionContext struct{ s *Session }

func (ec extensionContext) SessionID() string { return ec.s.header.ID }

func (ec extensionContext) Model() *ai.Model {
	ec.s.mu.Lock()
	defer ec.s.mu.Unlock()
	return cloneModel(ec.s.model)
}

func (ec extensionContext) ThinkingLevel() ThinkingLevel {
	ec.s.mu.Lock()
	defer ec.s.mu.Unlock()
	return ec.s.thinkingLevel
}

func (ec extensionContext) GetSystemPrompt() string {
	ec.s.mu.Lock()
	defer ec.s.mu.Unlock()
	return ec.s.systemPrompt
}

func (ec extensionContext) IsIdle() bool {
	ec.s.mu.Lock()
	defer ec.s.mu.Unlock()
	return !ec.s.closed && ec.s.settling == nil && ec.s.changing == nil
}

func (ec extensionContext) ActivePath(ctx context.Context) (Entries, error) {
	return ec.s.history(ctx, "", true, true)
}

func (ec extensionContext) SendSteer(text string, images ...ai.ImageContent) error {
	_, err := ec.s.Steer(context.Background(), Input{Text: text, Images: images})
	return err
}

func (ec extensionContext) SendFollowUp(text string, images ...ai.ImageContent) error {
	_, err := ec.s.FollowUp(context.Background(), Input{Text: text, Images: images})
	return err
}

func (ec extensionContext) RequestAbort() {
	_, _ = ec.s.requestAbort()
}

func (ec extensionContext) RequestCompact(instructions string) {
	ec.s.mu.Lock()
	run := ec.s.settling
	ec.s.mu.Unlock()
	go func() {
		if run != nil {
			<-run.done
			if run.err != nil && run.err.Kind == RunErrorAborted {
				return
			}
		}
		if _, err := ec.s.Compact(context.Background(), CompactOptions{CustomInstructions: instructions}); err != nil {
			slog.Warn("session: extension compaction request failed", "error", err)
		}
	}()
}

// Options 尚未提供宿主交互入口，缺少确认能力时不得默认授权。
func (extensionContext) Select(context.Context, string, []string) (int, error) {
	return -1, ErrNotImplemented
}

func (extensionContext) Confirm(context.Context, string, string) (bool, error) {
	return false, ErrNotImplemented
}

func (extensionContext) PromptInput(context.Context, string, string) (string, error) {
	return "", ErrNotImplemented
}

func (extensionContext) Notify(level, message string) {
	slog.Info("session: extension notification", "level", level, "message", message)
}
