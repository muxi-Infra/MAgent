package session

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

const (
	offloadMarkerPrefix        = "[offloaded: ref="
	truncateMarkerPrefix       = "[truncated: tool="
	defaultOffloadPreviewChars = 2000
	defaultReadOffloadLimit    = 200
	maxReadOffloadLimit        = 500
	maxReadOffloadChars        = 16000
)

// NewFileOffloadStore 返回将大工具输出落盘到 <baseDir>/<sessionID>/<toolCallID>.txt 的 OffloadStore。
func NewFileOffloadStore(baseDir string) OffloadStore {
	return &fileOffloadStore{baseDir: strings.TrimSpace(baseDir)}
}

// fileOffloadStore 将超大工具输出落盘到 <baseDir>/<sessionID>/<toolCallID>.txt。
type fileOffloadStore struct {
	baseDir string
}

func (s *fileOffloadStore) Save(ctx context.Context, sessionID, toolCallID, content string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.baseDir == "" {
		return "", fmt.Errorf("session: empty offload base dir")
	}
	dir := filepath.Join(s.baseDir, sanitizePathSegment(sessionID, "default"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	name := sanitizePathSegment(toolCallID, "tool") + ".txt"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", err
	}
	return path, nil
}

func (s *fileOffloadStore) Read(ctx context.Context, ref string, offset, limit int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	safePath, err := resolvePathWithinBase(s.baseDir, ref)
	if err != nil {
		return "", err
	}
	data, err := os.ReadFile(safePath)
	if err != nil {
		return "", err
	}

	if offset <= 0 {
		offset = 1
	}
	if limit <= 0 {
		limit = defaultReadOffloadLimit
	}
	if limit > maxReadOffloadLimit {
		limit = maxReadOffloadLimit
	}

	lines := strings.Split(string(data), "\n")
	totalLines := len(lines)
	if offset > totalLines {
		return fmt.Sprintf("[lines out of range: requested offset=%d, total_lines=%d]", offset, totalLines), nil
	}

	startIdx := offset - 1
	endLimit := min(startIdx+limit, totalLines)

	// 为头尾元信息预留空间，防止单次返回超过 L0 阈值引起二次卸载。
	const bodyBudget = maxReadOffloadChars - 512
	var body strings.Builder
	actualEnd := startIdx
	hitBudget := false
	for i := startIdx; i < endLimit; i++ {
		line := lines[i]
		runes := []rune(line)
		remaining := bodyBudget - utf8.RuneCountInString(body.String())
		if i > startIdx {
			remaining-- // 预留换行符
		}
		if remaining <= 0 {
			hitBudget = true
			break
		}
		if len(runes) > remaining {
			if i > startIdx {
				body.WriteByte('\n')
			}
			body.WriteString(string(runes[:remaining]))
			body.WriteString("...(line truncated)")
			actualEnd = i + 1
			hitBudget = true
			break
		}
		if i > startIdx {
			body.WriteByte('\n')
		}
		body.WriteString(line)
		actualEnd = i + 1
	}

	header := fmt.Sprintf("[lines %d-%d of %d]", offset, actualEnd, totalLines)
	if actualEnd < totalLines {
		nextOffset := actualEnd + 1
		return fmt.Sprintf("%s\n%s\n...[more lines available; use next_offset=%d]", header, body.String(), nextOffset), nil
	}
	if hitBudget {
		return fmt.Sprintf("%s\n%s\n...[final line truncated at char limit; no further lines]", header, body.String()), nil
	}
	return fmt.Sprintf("%s\n%s", header, body.String()), nil
}

func isWithinBase(baseDir, target string) bool {
	rel, err := filepath.Rel(baseDir, target)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func resolvePathWithinBase(baseDir, ref string) (string, error) {
	if strings.TrimSpace(baseDir) == "" {
		return "", fmt.Errorf("session: empty offload base dir")
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", fmt.Errorf("session: empty offload ref")
	}
	baseAbs, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	refAbs, err := filepath.Abs(ref)
	if err != nil {
		return "", err
	}
	if !isWithinBase(baseAbs, refAbs) {
		return "", fmt.Errorf("session: offload ref %q escapes base directory", ref)
	}
	if baseReal, err := filepath.EvalSymlinks(baseAbs); err == nil {
		if refReal, err := filepath.EvalSymlinks(refAbs); err == nil {
			if !isWithinBase(baseReal, refReal) {
				return "", fmt.Errorf("session: offload ref %q escapes base directory via symlink", ref)
			}
		}
	}
	return refAbs, nil
}

func sanitizePathSegment(raw, fallback string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	cleaned := strings.Trim(b.String(), "_")
	if cleaned == "" || cleaned == "." || cleaned == ".." {
		return fallback
	}
	return cleaned
}

// offloadToolResult 在大文本工具结果进入转录前执行外部卸载或受控截断，保留可回读指针与预览。
func offloadToolResult(
	ctx context.Context,
	policy *ContextPolicy,
	sessionID string,
	call ToolCall,
	result ToolResult,
) (ToolResult, *ToolOutputOffloaded) {
	if policy == nil || policy.OffloadThresholdChars <= 0 || len(result.Content) == 0 {
		return result, nil
	}

	combined, nonTexts, ok := splitTextContent(result.Content)
	if !ok {
		return result, nil
	}
	if strings.HasPrefix(combined, offloadMarkerPrefix) || strings.HasPrefix(combined, truncateMarkerPrefix) {
		return result, nil
	}

	origChars := utf8.RuneCountInString(combined)
	if origChars <= policy.OffloadThresholdChars {
		return result, nil
	}

	preview := buildOutputPreview(combined, defaultOffloadPreviewChars, result.IsError)
	previewChars := utf8.RuneCountInString(preview)
	lines := strings.Count(combined, "\n") + 1

	var ref string
	if policy.OffloadStore != nil {
		savedRef, err := policy.OffloadStore.Save(ctx, sessionID, call.ID, combined)
		if err != nil {
			slog.Warn("session: failed to offload tool output, falling back to truncation",
				"session_id", sessionID, "tool_call_id", call.ID, "tool_name", call.Name, "error", err)
		} else {
			ref = savedRef
		}
	}

	notice := formatOffloadNotice(ref, call.Name, lines, origChars, preview)

	next := result
	next.Content = make([]ai.Content, 0, 1+len(nonTexts))
	next.Content = append(next.Content, ai.TextContent{Text: notice})
	next.Content = append(next.Content, nonTexts...)

	ev := &ToolOutputOffloaded{
		ToolCallID:    call.ID,
		ToolName:      call.Name,
		OriginalChars: origChars,
		PreviewChars:  previewChars,
		OffloadRef:    ref,
	}
	return next, ev
}

func formatOffloadNotice(ref, toolName string, lines, origChars int, preview string) string {
	if ref != "" {
		quotedRef := strconv.Quote(ref)
		return fmt.Sprintf(
			"%s%s tool=%s lines=%d chars=%d]\n%s\n...[output truncated; full output saved to %s, read with offset/limit if needed]",
			offloadMarkerPrefix, quotedRef, toolName, lines, origChars, preview, quotedRef,
		)
	}
	return fmt.Sprintf(
		"%s%s lines=%d chars=%d]\n%s\n...[output truncated; remaining content omitted]",
		truncateMarkerPrefix, toolName, lines, origChars, preview,
	)
}

// splitTextContent 拆分内容中的文本块与非文本块；若不存在文本块则返回 ok=false。
func splitTextContent(content []ai.Content) (combined string, nonTexts []ai.Content, ok bool) {
	if len(content) == 0 {
		return "", nil, false
	}
	var texts []string
	for _, c := range content {
		if tc, isText := c.(ai.TextContent); isText {
			texts = append(texts, tc.Text)
		} else {
			nonTexts = append(nonTexts, c)
		}
	}
	if len(texts) == 0 {
		return "", nonTexts, false
	}
	return strings.Join(texts, "\n"), nonTexts, true
}

// parseOffloadRef 从卸载消息头部无损提取引用指针，兼容包含空格或特殊字符的路径。
func parseOffloadRef(text string) string {
	if !strings.HasPrefix(text, offloadMarkerPrefix) {
		return ""
	}
	rest := strings.TrimPrefix(text, offloadMarkerPrefix)
	if strings.HasPrefix(rest, `"`) {
		end := 1
		escaped := false
		for end < len(rest) {
			ch := rest[end]
			if escaped {
				escaped = false
			} else if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				if unquoted, err := strconv.Unquote(rest[:end+1]); err == nil {
					return unquoted
				}
				break
			}
			end++
		}
	}
	if idx := strings.IndexAny(rest, " \n]"); idx > 0 {
		return rest[:idx]
	}
	return ""
}

// buildOutputPreview 生成受控预览；错误输出保留头尾以保住关键报错信息。
func buildOutputPreview(text string, maxChars int, isError bool) string {
	if maxChars <= 0 {
		return ""
	}
	runes := []rune(text)
	if len(runes) <= maxChars {
		return text
	}
	if !isError || maxChars < 40 {
		return string(runes[:maxChars])
	}
	head := maxChars / 2
	tail := maxChars - head
	return string(runes[:head]) + "\n...(middle omitted)...\n" + string(runes[len(runes)-tail:])
}
