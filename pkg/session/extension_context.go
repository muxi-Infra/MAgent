package session

import (
	"context"
	"log/slog"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// extensionContext 只暴露扩展契约中的能力，回调不能直接等待当前运行结束。
type extensionContext struct{ s *Session }

func (ec extensionContext) SessionID() string { return ec.s.history.SessionID() }

func (ec extensionContext) Model() *ai.Model {
	return ec.s.history.Model()
}

func (ec extensionContext) ThinkingLevel() ThinkingLevel {
	return ec.s.history.ThinkingLevel()
}

func (ec extensionContext) GetSystemPrompt() string {
	return ec.s.history.SystemPrompt()
}

func (ec extensionContext) IsIdle() bool {
	return ec.s.life.IsIdle()
}

func (ec extensionContext) ActivePath(ctx context.Context) (Entries, error) {
	return ec.s.historySnapshot(ctx, "", true, true)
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
	_, _ = ec.s.life.RequestAbort(ec.s.abortCallbacks())
}

func (ec extensionContext) RequestCompact(instructions string) {
	opts := CompactOptions{CustomInstructions: instructions}
	if endChange, startIdle := ec.s.life.ScheduleCompact(opts); startIdle {
		ec.s.startCompactAsync(opts, endChange)
	}
}

func (ec extensionContext) host() Host {
	if ec.s == nil {
		return nil
	}
	return ec.s.opts.Host
}

// Select 委托宿主完成交互；未配置宿主时返回 ErrNotImplemented。
func (ec extensionContext) Select(ctx context.Context, title string, options []string) (int, error) {
	host := ec.host()
	if host == nil {
		return -1, ErrNotImplemented
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	return host.Select(ctx, title, options)
}

// Confirm 委托宿主完成确认；未配置宿主时 fail-closed 并由调用方处理 ErrNotImplemented。
func (ec extensionContext) Confirm(ctx context.Context, title, message string) (bool, error) {
	host := ec.host()
	if host == nil {
		return false, ErrNotImplemented
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return host.Confirm(ctx, title, message)
}

// PromptInput 委托宿主采集文本输入。
func (ec extensionContext) PromptInput(ctx context.Context, title, placeholder string) (string, error) {
	host := ec.host()
	if host == nil {
		return "", ErrNotImplemented
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return host.PromptInput(ctx, title, placeholder)
}

// Notify 优先交给宿主展示，未配置宿主时退回结构化日志。
func (ec extensionContext) Notify(level, message string) {
	if host := ec.host(); host != nil {
		host.Notify(level, message)
		return
	}
	slog.Info("session: extension notification", "level", level, "message", message)
}
