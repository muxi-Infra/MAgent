package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"

	"github.com/chzyer/readline"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type cliConfig struct {
	sessionFile    string
	profileDir     string
	profileName    string
	skillsDir      string
	systemOverride string
}

// cliSessionHolder 线程安全地托管当前活跃 Session 与订阅句柄，消除信号协程与 /new 间的竞态。
type cliSessionHolder struct {
	mu           sync.Mutex
	sess         *session.Session
	unsub        func()
	models       *ai.Models
	model        *ai.Model
	sessionFile  string
	tools        []agent.Tool
	systemPrompt string
	printer      *streamPrinter
}

func (h *cliSessionHolder) open(ctx context.Context) error {
	st, err := openOrCreateStore(ctx, h.sessionFile)
	if err != nil {
		return fmt.Errorf("打开会话存储失败: %w", err)
	}
	sess, err := session.Open(ctx, session.Options{
		Models:              h.models,
		Model:               h.model,
		Store:               st,
		Tools:               h.tools,
		SystemPromptBuilder: session.StaticSystemPrompt(h.systemPrompt),
	})
	if err != nil {
		_ = st.Close()
		return fmt.Errorf("打开会话失败: %w", err)
	}
	unsub := sess.Subscribe(h.printer.onEvent)

	h.mu.Lock()
	oldSess, oldUnsub := h.sess, h.unsub
	h.sess, h.unsub = sess, unsub
	h.mu.Unlock()

	if oldUnsub != nil {
		oldUnsub()
	}
	if oldSess != nil {
		_ = oldSess.Close(context.Background())
	}
	return nil
}

func (h *cliSessionHolder) reset(ctx context.Context) error {
	h.closeCurrent()
	_ = os.Remove(h.sessionFile)
	return h.open(ctx)
}

func (h *cliSessionHolder) current() *session.Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sess
}

func (h *cliSessionHolder) abort() {
	if s := h.current(); s != nil {
		_ = s.Abort(context.Background())
	}
}

func (h *cliSessionHolder) closeCurrent() {
	h.mu.Lock()
	sess, unsub := h.sess, h.unsub
	h.sess, h.unsub = nil, nil
	h.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	if sess != nil {
		_ = sess.Close(context.Background())
	}
}

func main() {
	cfg := cliConfig{}
	flag.StringVar(&cfg.sessionFile, "session", "chat-session.jsonl", "会话转录文件路径（存在则自动恢复）")
	flag.StringVar(&cfg.profileDir, "profile-dir", "", "AgentProfile 目录（默认自动探测 profiles 目录）")
	flag.StringVar(&cfg.profileName, "profile", "assistant", "要使用的 AgentProfile 名称")
	flag.StringVar(&cfg.skillsDir, "skills-dir", "", "技能目录（默认自动探测 skills 目录）")
	flag.StringVar(&cfg.systemOverride, "system", "", "覆盖 Profile 中的系统提示词（可选）")
	flag.Parse()

	cfg.profileDir = resolveDefaultDir(cfg.profileDir, "example/cli_chat/profiles", "profiles")
	cfg.skillsDir = resolveDefaultDir(cfg.skillsDir, "example/cli_chat/skills", "skills")

	if err := runCLI(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "%s错误: %v%s\n", ansiRed, err, ansiReset)
		os.Exit(1)
	}
}

func runCLI(cfg cliConfig) error {
	ctx := context.Background()
	profile, model, holder, skillMetas, err := assembleCLI(ctx, cfg)
	if err != nil {
		return err
	}
	defer holder.closeCurrent()

	var running atomic.Bool
	quitRequested := watchSignals(holder, &running)
	defer quitRequested()

	printBanner(profile, model, holder.tools, skillMetas, cfg.sessionFile)
	return runREPL(ctx, holder, &running, skillMetas)
}

func assembleCLI(ctx context.Context, cfg cliConfig) (runtime.AgentProfile, *ai.Model, *cliSessionHolder, []runtime.SkillMeta, error) {
	provider, model, err := detectProviderFromEnv()
	if err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, fmt.Errorf("获取工作目录失败: %w", err)
	}

	profile, err := loadSelectedProfile(cfg.profileDir, cfg.profileName)
	if err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, fmt.Errorf("加载 Profile 失败: %w", err)
	}

	toolReg, err := runtime.NewToolRegistry(newWorkspaceTools(cwd)...)
	if err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, fmt.Errorf("注册工具失败: %w", err)
	}
	selectedTools, err := toolReg.Select(profile.Tools)
	if err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, fmt.Errorf("筛选工具失败: %w", err)
	}

	systemPrompt := profile.SystemPrompt
	if strings.TrimSpace(cfg.systemOverride) != "" {
		systemPrompt = cfg.systemOverride
	}
	var skillMetas []runtime.SkillMeta
	if len(profile.Skills) > 0 && strings.TrimSpace(cfg.skillsDir) != "" {
		skillReg := runtime.NewSkillRegistryFromFS(os.DirFS(cfg.skillsDir), ".")
		indexPrompt, metas, loadTool, err := runtime.PrepareSkills(ctx, skillReg, profile.Skills)
		if err != nil {
			return runtime.AgentProfile{}, nil, nil, nil, fmt.Errorf("加载技能失败: %w", err)
		}
		if indexPrompt != "" {
			systemPrompt = systemPrompt + "\n\n" + indexPrompt
		}
		if loadTool != nil {
			selectedTools = append(selectedTools, loadTool)
		}
		skillMetas = metas
	}

	holder := &cliSessionHolder{
		models:       ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}}),
		model:        model,
		sessionFile:  cfg.sessionFile,
		tools:        selectedTools,
		systemPrompt: systemPrompt,
		printer:      newStreamPrinter(),
	}
	if err := holder.open(ctx); err != nil {
		return runtime.AgentProfile{}, nil, nil, nil, err
	}
	return profile, model, holder, skillMetas, nil
}

// watchSignals 在生成期间按 Ctrl+C 中断本次输出；空闲时优雅关闭会话并退出。
func watchSignals(holder *cliSessionHolder, running *atomic.Bool) func() {
	sigCh := make(chan os.Signal, 2)
	done := make(chan struct{})
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		for {
			select {
			case <-done:
				return
			case <-sigCh:
				if running.Load() {
					holder.abort()
					continue
				}
				fmt.Printf("\n%s再见！%s\n", ansiDim, ansiReset)
				holder.closeCurrent()
				os.Exit(0)
			}
		}
	}()

	return func() {
		signal.Stop(sigCh)
		close(done)
	}
}

func runREPL(ctx context.Context, holder *cliSessionHolder, running *atomic.Bool, skillMetas []runtime.SkillMeta) error {
	// 使用 \001...\002 包裹不可见 ANSI 转义序列，避免 readline 计算提示符宽度错位导致退格异常。
	prompt := fmt.Sprintf("\001%s\002You> \001%s\002", ansiBold+ansiGreen, ansiReset)
	rl, err := readline.NewEx(&readline.Config{
		Prompt:          prompt,
		AutoComplete:    buildCompleter(skillMetas),
		InterruptPrompt: "^C",
		EOFPrompt:       "exit",
	})
	if err != nil {
		return fmt.Errorf("初始化终端行编辑器失败: %w", err)
	}
	defer func() { _ = rl.Close() }()

	fmt.Println()
	for {
		line, err := rl.Readline()
		if errors.Is(err, readline.ErrInterrupt) || errors.Is(err, io.EOF) {
			fmt.Printf("%s再见！%s\n", ansiDim, ansiReset)
			return nil
		}
		if err != nil {
			return err
		}

		input := strings.TrimSpace(line)
		if input == "" {
			continue
		}

		if strings.HasPrefix(input, "/") {
			exit, err := handleSlashCommand(ctx, input, holder, running, skillMetas)
			if err != nil {
				return err
			}
			if exit {
				return nil
			}
			continue
		}

		runPromptTurn(ctx, holder, running, input)
	}
}

func buildCompleter(skillMetas []runtime.SkillMeta) *readline.PrefixCompleter {
	items := []readline.PrefixCompleterInterface{
		readline.PcItem("/help"),
		readline.PcItem("/tools"),
		readline.PcItem("/skills"),
		readline.PcItem("/new"),
		readline.PcItem("/exit"),
		readline.PcItem("/quit"),
	}
	for _, s := range skillMetas {
		items = append(items, readline.PcItem("/"+s.Name))
	}
	return readline.NewPrefixCompleter(items...)
}

func handleSlashCommand(ctx context.Context, raw string, holder *cliSessionHolder, running *atomic.Bool, skillMetas []runtime.SkillMeta) (exit bool, err error) {
	cmd, rest := splitSlashCommand(raw)

	switch cmd {
	case "/exit", "/quit":
		fmt.Printf("%s再见！%s\n", ansiDim, ansiReset)
		return true, nil
	case "/help":
		printHelp()
	case "/tools":
		printTools(holder.tools)
	case "/skills":
		printSkills(skillMetas)
	case "/new":
		if err := holder.reset(ctx); err != nil {
			return false, err
		}
		fmt.Printf("%s✓ 已开启全新会话 (%s)%s\n", ansiGreen, holder.sessionFile, ansiReset)
	default:
		if skillName, ok := matchSkillCommand(cmd, skillMetas); ok {
			prompt := buildSkillInvocationPrompt(skillName, rest)
			runPromptTurn(ctx, holder, running, prompt)
			return false, nil
		}
		fmt.Printf("%s未知命令 %q，输入 /help 查看可用命令。%s\n", ansiYellow, cmd, ansiReset)
	}
	return false, nil
}

func splitSlashCommand(raw string) (cmd, rest string) {
	if idx := strings.IndexFunc(raw, unicode.IsSpace); idx >= 0 {
		return raw[:idx], strings.TrimSpace(raw[idx:])
	}
	return raw, ""
}

func matchSkillCommand(cmd string, skillMetas []runtime.SkillMeta) (string, bool) {
	name := strings.TrimPrefix(cmd, "/")
	for _, s := range skillMetas {
		if s.Name == name {
			return s.Name, true
		}
	}
	return "", false
}

// buildSkillInvocationPrompt 将 /<skill-name> 转化为显式调用 load_skill 工具的对话指令。
func buildSkillInvocationPrompt(skillName, task string) string {
	if task == "" {
		return fmt.Sprintf("请先调用 load_skill 工具加载技能 %q 的完整说明，然后简述你可以如何使用它协助我。", skillName)
	}
	return fmt.Sprintf("请先调用 load_skill 工具加载技能 %q 的完整说明，并严格遵循其指引完成以下任务：\n%s", skillName, task)
}

func runPromptTurn(ctx context.Context, holder *cliSessionHolder, running *atomic.Bool, input string) {
	sess := holder.current()
	if sess == nil {
		return
	}
	holder.printer.beginPrompt()
	fmt.Printf("%sAI>%s ", ansiBold+ansiCyan, ansiReset)
	running.Store(true)
	if _, err := sess.Prompt(ctx, session.Input{Text: input}); err != nil {
		running.Store(false)
		fmt.Fprintf(os.Stderr, "\n%s发送失败: %v%s\n", ansiRed, err, ansiReset)
		return
	}
	err := sess.WaitForIdle(ctx)
	running.Store(false)
	if err != nil {
		var runErr *session.RunError
		if errors.As(err, &runErr) && runErr.Kind == session.RunErrorAborted {
			fmt.Printf("\n%s[已中断本次生成]%s\n", ansiYellow, ansiReset)
			return
		}
		fmt.Fprintf(os.Stderr, "\n%s运行出错: %v%s\n", ansiRed, err, ansiReset)
		return
	}
	fmt.Println()
}

func openOrCreateStore(ctx context.Context, path string) (store.Store, error) {
	if _, err := os.Stat(path); err == nil {
		return jsonl.Open(ctx, path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return jsonl.Create(ctx, path, store.SessionHeader{
		ID:      fmt.Sprintf("cli-%d", time.Now().Unix()),
		Version: jsonl.CurrentVersion,
	})
}

func resolveDefaultDir(explicit string, candidates ...string) string {
	if strings.TrimSpace(explicit) != "" {
		return explicit
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return candidates[0]
}

func loadSelectedProfile(dir, name string) (runtime.AgentProfile, error) {
	profiles, err := runtime.LoadProfilesFromDir(dir)
	if err != nil {
		return runtime.AgentProfile{}, err
	}
	for _, p := range profiles {
		if p.Name == name {
			return p, nil
		}
	}
	return runtime.AgentProfile{}, fmt.Errorf("%w: %s", runtime.ErrProfileNotFound, name)
}

func printBanner(profile runtime.AgentProfile, model *ai.Model, tools []agent.Tool, skills []runtime.SkillMeta, sessionFile string) {
	fmt.Printf("%s╭──────────────────────────────────────────────────────╮%s\n", ansiCyan, ansiReset)
	fmt.Printf("%s│%s %sMAgent CLI%s · profile=%s · %s/%s\n", ansiCyan, ansiReset, ansiBold, ansiReset, profile.Name, model.Provider, model.ID)
	fmt.Printf("%s│%s tools=%d · skills=%d · session=%s\n", ansiCyan, ansiReset, len(tools), len(skills), filepath.Base(sessionFile))
	fmt.Printf("%s╰──────────────────────────────────────────────────────╯%s\n", ansiCyan, ansiReset)
	fmt.Printf("%s输入消息开始对话；生成中按 Ctrl+C 可中断；输入 /help 查看命令。%s\n", ansiDim, ansiReset)
}

func printHelp() {
	fmt.Println("可用命令:")
	fmt.Println("  /help           查看帮助")
	fmt.Println("  /tools          查看当前 Profile 挂载的工具列表")
	fmt.Println("  /skills         查看当前 Profile 挂载的技能目录（按需加载）")
	fmt.Println("  /<skill> [任务] 显式调用指定技能（支持 Tab 自动补全）")
	fmt.Println("  /new            清空历史记录并开启全新会话")
	fmt.Println("  /exit           退出程序（同 /quit）")
}

func printTools(tools []agent.Tool) {
	fmt.Printf("已挂载 %d 个工具:\n", len(tools))
	for _, t := range tools {
		decl := t.Declaration()
		fmt.Printf("  - %s%s%s: %s\n", ansiBold, decl.Name, ansiReset, decl.Description)
	}
}

func printSkills(skills []runtime.SkillMeta) {
	fmt.Printf("已挂载 %d 个技能（渐进式按需加载，也可输入 /<技能名> 显式触发）:\n", len(skills))
	for _, s := range skills {
		fmt.Printf("  - %s%s%s: %s\n", ansiBold, s.Name, ansiReset, s.Description)
	}
}
