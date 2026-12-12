package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

const (
	ansiReset  = "\033[0m"
	ansiDim    = "\033[2m"
	ansiBold   = "\033[1m"
	ansiCyan   = "\033[36m"
	ansiGreen  = "\033[32m"
	ansiYellow = "\033[33m"
	ansiRed    = "\033[31m"
)

// streamPrinter 负责将 Session 事件流式渲染到终端（含思考过程、工具调用参数与用量摘要）。
type streamPrinter struct {
	mu            sync.Mutex
	printedText   int
	printedThink  int
	inThink       bool
	needAssistant bool
	toolStartedAt map[string]time.Time
	totalInput    int
	totalOutput   int
	turnStart     time.Time
}

func newStreamPrinter() *streamPrinter {
	return &streamPrinter{
		toolStartedAt: make(map[string]time.Time),
	}
}

func (p *streamPrinter) beginPrompt() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.printedText = 0
	p.printedThink = 0
	p.inThink = false
	p.needAssistant = false
	p.totalInput = 0
	p.totalOutput = 0
	p.turnStart = time.Now()
	clear(p.toolStartedAt)
}

func (p *streamPrinter) onEvent(_ context.Context, ev session.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch e := ev.(type) {
	case session.MessageUpdate:
		if e.Partial == nil {
			return
		}
		think, text := extractAssistantBlocks(e.Partial)
		if len(think) > p.printedThink {
			if !p.inThink {
				fmt.Printf("%s[思考] ", ansiDim)
				p.inThink = true
			}
			fmt.Print(think[p.printedThink:])
			p.printedThink = len(think)
		}
		if len(text) > p.printedText {
			if p.inThink {
				fmt.Printf("%s\n", ansiReset)
				p.inThink = false
				p.needAssistant = true
			}
			if p.needAssistant {
				fmt.Printf("\n%sAI>%s ", ansiBold+ansiCyan, ansiReset)
				p.needAssistant = false
			}
			fmt.Print(text[p.printedText:])
			p.printedText = len(text)
		}

	case session.MessageEnd:
		if p.inThink {
			fmt.Print(ansiReset)
			p.inThink = false
		}
		if sm, ok := e.Message.(agent.StandardMessage); ok {
			if am, ok := sm.Message.(*ai.AssistantMessage); ok {
				p.totalInput += am.Usage.Input
				p.totalOutput += am.Usage.Output
				p.printedText = 0
				p.printedThink = 0
			}
		}

	case session.ToolExecutionStart:
		if p.inThink {
			fmt.Print(ansiReset)
			p.inThink = false
		}
		p.toolStartedAt[e.ToolCallID] = time.Now()
		args := strings.TrimSpace(string(e.Arguments))
		if runes := []rune(args); len(runes) > 80 {
			args = string(runes[:80]) + "..."
		}
		fmt.Printf("\n%s⚙ 工具调用:%s %s %s%s%s", ansiYellow, ansiReset, e.ToolName, ansiDim, args, ansiReset)

	case session.ToolExecutionEnd:
		elapsed := ""
		if start, ok := p.toolStartedAt[e.ToolCallID]; ok {
			elapsed = fmt.Sprintf(" (%s)", time.Since(start).Round(time.Millisecond))
			delete(p.toolStartedAt, e.ToolCallID)
		}
		if e.Result.IsError {
			fmt.Printf(" %s✗ 失败%s%s", ansiRed, elapsed, ansiReset)
		} else {
			fmt.Printf(" %s✓ 完成%s%s", ansiGreen, elapsed, ansiReset)
		}
		p.needAssistant = true

	case session.AgentSettled:
		if e.Err == nil && (p.totalInput > 0 || p.totalOutput > 0) {
			fmt.Printf("\n%s[耗时 %s · tokens: in=%d, out=%d]%s",
				ansiDim, time.Since(p.turnStart).Round(time.Millisecond), p.totalInput, p.totalOutput, ansiReset)
		}
	}
}

func extractAssistantBlocks(msg *ai.AssistantMessage) (thinking, text string) {
	var thinkBuf, textBuf strings.Builder
	for _, block := range msg.Content {
		switch b := block.(type) {
		case ai.ThinkingContent:
			thinkBuf.WriteString(b.Thinking)
		case ai.TextContent:
			textBuf.WriteString(b.Text)
		}
	}
	return thinkBuf.String(), textBuf.String()
}
