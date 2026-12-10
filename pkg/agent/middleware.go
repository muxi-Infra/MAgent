package agent

import (
	"bytes"
	"context"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/schema"
)

// ToolLookup 按工具名查找工具定义，既可直接传入 ToolRegistry.Get，
// 也兼容 Runner 在轮间动态换工具后按当前工具集查找。
type ToolLookup func(name string) (Tool, bool)

// NewSchemaValidator 返回工具入参 JSON Schema 校验中间件。
// 校验失败时将错误编码为 IsError 的 ToolResult 喂回模型自纠，而不中断循环；
// 校验通过后填充 call.Validated 供后续拦截器与工具执行消费。
func NewSchemaValidator(lookup ToolLookup) ToolMiddleware {
	var mu sync.RWMutex
	cache := make(map[string]*schema.Schema)
	return func(next ToolExecutor) ToolExecutor {
		return func(ctx context.Context, call ToolCallRequest) (ToolResult, error) {
			if lookup == nil {
				return next(ctx, call)
			}
			tool, ok := lookup(call.ToolName)
			if !ok || tool == nil {
				return next(ctx, call)
			}
			params := bytes.TrimSpace(tool.Decl().Parameters)
			if len(params) == 0 {
				call.Validated = call.Arguments
				return next(ctx, call)
			}
			key := string(params)
			var compiled *schema.Schema
			mu.RLock()
			compiled, ok = cache[key]
			mu.RUnlock()
			if !ok {
				var err error
				compiled, err = schema.Compile(params)
				if err != nil {
					return ToolResult{Content: []ai.Block{ai.TextBlock{Text: err.Error()}}, IsError: true}, nil
				}
				mu.Lock()
				cache[key] = compiled
				mu.Unlock()
			}
			err := compiled.Validate(call.Arguments)
			if err != nil {
				return ToolResult{Content: []ai.Block{ai.TextBlock{Text: err.Error()}}, IsError: true}, nil
			}
			call.Validated = call.Arguments
			return next(ctx, call)
		}
	}
}

// TimeoutAndTruncate 返回单次工具执行的超时控制与 UTF-8 安全输出截断中间件。
// timeout <= 0 时不额外注入超时；maxBytes <= 0 时不做输出截断。
func TimeoutAndTruncate(timeout time.Duration, maxBytes int) ToolMiddleware {
	return func(next ToolExecutor) ToolExecutor {
		return func(ctx context.Context, call ToolCallRequest) (ToolResult, error) {
			// 注入timeout
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)

				defer cancel()
			}
			res, err := next(ctx, call)
			if err != nil {
				return res, err
			}
			// maxBytes截断
			if maxBytes > 0 && len(res.Content) > 0 {
				blocks := make([]ai.Block, len(res.Content))
				copy(blocks, res.Content)
				for i, b := range blocks {
					if textBlock, ok := b.(ai.TextBlock); ok {
						if len(textBlock.Text) <= maxBytes {
							continue
						}
						cut := maxBytes
						for cut > 0 && !utf8.RuneStart(textBlock.Text[cut]) {
							cut--
						}
						textBlock.Text = textBlock.Text[:cut] + "\n... (truncated)"
						blocks[i] = textBlock
					}
				}
				res.Content = blocks
			}
			return res, nil
		}
	}
}
