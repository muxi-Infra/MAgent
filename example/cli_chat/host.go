package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/chzyer/readline"
)

// cliHost 实现 session.Host，复用 REPL 的 readline 实例完成审批与交互提示。
type cliHost struct {
	mu         sync.Mutex
	rl         *readline.Instance
	basePrompt string
}

func (h *cliHost) setReader(rl *readline.Instance, prompt string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rl = rl
	h.basePrompt = prompt
}

func (h *cliHost) readLine(prompt string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rl == nil {
		return "", errors.New("host UI unavailable")
	}
	h.rl.SetPrompt(prompt)
	defer h.rl.SetPrompt(h.basePrompt)
	line, err := h.rl.Readline()
	if errors.Is(err, readline.ErrInterrupt) {
		return "", context.Canceled
	}
	return strings.TrimSpace(line), err
}

func (h *cliHost) Select(ctx context.Context, title string, options []string) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	var sb strings.Builder
	sb.WriteString(title)
	for i, opt := range options {
		fmt.Fprintf(&sb, "\n  %d) %s", i+1, opt)
	}
	fmt.Printf("%s\n", sb.String())
	answer, err := h.readLine("选择序号> ")
	if err != nil {
		return -1, err
	}
	idx, err := strconv.Atoi(answer)
	if err != nil || idx < 1 || idx > len(options) {
		return -1, fmt.Errorf("无效选项: %q", answer)
	}
	return idx - 1, nil
}

func (h *cliHost) Confirm(ctx context.Context, title, message string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	answer, err := h.readLine(fmt.Sprintf("%s - %s [y/N]: ", title, message))
	if err != nil {
		return false, err
	}
	answer = strings.ToLower(answer)
	return answer == "y" || answer == "yes", nil
}

func (h *cliHost) PromptInput(ctx context.Context, title, placeholder string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	prompt := title
	if placeholder != "" {
		prompt = fmt.Sprintf("%s (%s): ", title, placeholder)
	}
	return h.readLine(prompt)
}

func (h *cliHost) Notify(level, message string) {
	fmt.Printf("\n[%s] %s\n", level, message)
}
