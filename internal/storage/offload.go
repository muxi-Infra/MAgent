package storage

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/session"
)

var (
	// ErrOffloadAccessDenied 表示卸载键缺失或越出当前 (app_id, session_id) 会话作用域。
	ErrOffloadAccessDenied = errors.New("storage: offload key escapes session scope")
	// ErrOffloadTooLarge 表示卸载对象超过单对象读写体积上限（默认 16 MiB）。
	ErrOffloadTooLarge = errors.New("storage: offload object exceeds size limit")
)

const (
	defaultOffloadRequestTimeout = 30 * time.Second
	defaultOffloadMaxObjectBytes = 16 << 20  // 16 MiB（Save / ReadRaw / Search 扫描硬上限）
	defaultOffloadMaxLineBytes   = 256 << 10 // 256 KiB（流式逐行最大缓冲，防无换行大 JSON OOM）
	defaultOffloadReadLimit      = 200
	maxOffloadReadLimit          = 500
	maxOffloadReadChars          = 16000
	offloadReadBodyBudget        = maxOffloadReadChars - 512 // 为头尾元信息留余量，防回读输出触发二次卸载
	defaultOffloadSearchLimit    = 50
	maxOffloadSearchLimit        = 200
	maxOffloadSearchPatternBytes = 1024
	defaultOffloadListPageSize   = 1000
	maxOffloadDeleteBatchSize    = 1000
	maxOffloadScopeSegmentLen    = 255
	maxOffloadToolSegmentLen     = 128
	maxOffloadRefSegmentLen      = 192
	readStreamBufBytes           = 8 * 1024
	searchStreamBufBytes         = 16 * 1024
)

var offloadRandFallbackSeq atomic.Uint64

// ListKeysResult 描述按前缀分页列举 OSS 对象键的单页结果。
type ListKeysResult struct {
	Keys                  []string
	NextContinuationToken string
	IsTruncated           bool
}

// ObjectClient 定义面向 OSS 对象存储的最小外部客户端端口（生产 S3 适配器与测试 fake 共用此防腐层）。
type ObjectClient interface {
	PutObject(ctx context.Context, key string, body io.Reader, size int64) error
	GetObject(ctx context.Context, key string) (io.ReadCloser, error)
	ListKeysPage(ctx context.Context, prefix, continuationToken string, maxKeys int) (ListKeysResult, error)
	DeleteKeys(ctx context.Context, keys []string) error
}

// OffloadService 对 registry 与 service 暴露的抽象接口（替代具体 *OffloadRepo 指针依赖）。
// 当 sessionID 为空时（例如 registry 用于让 Runtime 自省暴露 read_offload/grep_offload/stage_offload），
// 返回的 OffloadStore 必须以 fail-closed 拒绝所有读写调用；实际 Run 必须由 service 用具体 sessionID 覆盖。
type OffloadService interface {
	ForSession(appID, sessionID string) session.OffloadStore
	DeleteSession(ctx context.Context, appID, sessionID string) error
}

// OffloadOption 配置 OffloadRepo 的运行参数。
type OffloadOption func(*OffloadRepo)

// WithOffloadTimeout 设置单次 OSS 请求的兜底超时（仅当上层 ctx 未设置更短 deadline 时生效）。
func WithOffloadTimeout(timeout time.Duration) OffloadOption {
	return func(r *OffloadRepo) {
		if timeout > 0 {
			r.requestTimeout = timeout
		}
	}
}

// Ping 校验底层对象存储连通性与桶权限（生产 S3 客户端走 HeadBucket，自定义客户端回退单键列举）。
func (r *OffloadRepo) Ping(ctx context.Context) error {
	if r == nil || r.client == nil {
		return ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	opCtx, cancel := withFallbackTimeout(ctx, r.requestTimeout)
	defer cancel()

	if pinger, ok := r.client.(interface{ Ping(context.Context) error }); ok {
		return pinger.Ping(opCtx)
	}
	_, err := r.client.ListKeysPage(opCtx, r.prefix, "", 1)
	return err
}

// OffloadRepo 将 OSS 逻辑键布局、跨租户前缀防越权、流式检索读取与分页会话清理收口为单个深模块。
type OffloadRepo struct {
	client          ObjectClient
	prefix          string
	requestTimeout  time.Duration
	maxObjectBytes  int64
	maxScanBytes    int64
	maxLineBytes    int
	listPageSize    int
	deleteBatchSize int
}

var _ OffloadService = (*OffloadRepo)(nil)

// NewOffloadRepo 构造 OSS 上下文卸载存储模块，拒绝 nil 客户端。
func NewOffloadRepo(client ObjectClient, prefix string, opts ...OffloadOption) (*OffloadRepo, error) {
	if client == nil {
		return nil, ErrInvalidInput
	}
	r := &OffloadRepo{
		client:          client,
		prefix:          strings.Trim(strings.TrimSpace(prefix), "/"),
		requestTimeout:  defaultOffloadRequestTimeout,
		maxObjectBytes:  defaultOffloadMaxObjectBytes,
		maxScanBytes:    defaultOffloadMaxObjectBytes,
		maxLineBytes:    defaultOffloadMaxLineBytes,
		listPageSize:    defaultOffloadListPageSize,
		deleteBatchSize: maxOffloadDeleteBatchSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r, nil
}

// ForSession 返回绑定到指定 (appID, sessionID) 的 session.OffloadStore（同时实现 OffloadSearcher 与 OffloadRawReader）。
// 不变量：Save 生成纯逻辑键 <app_id>/<session_id>/<tool_segment>；Read / Search / ReadRaw 硬校验 ref 必须匹配当前前缀。
func (r *OffloadRepo) ForSession(appID, sessionID string) session.OffloadStore {
	return &scopedOffloadStore{
		repo:      r,
		appID:     appID,
		sessionID: sessionID,
	}
}

// DeleteSession 同步分页列举并批量删除指定会话下的全部 OSS 卸载对象（供会话归档与 ephemeral 结算调用）。
func (r *OffloadRepo) DeleteSession(ctx context.Context, appID, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || r.client == nil {
		return ErrInvalidInput
	}
	if !isSafeKeySegment(appID, maxOffloadScopeSegmentLen) || !isSafeKeySegment(sessionID, maxOffloadScopeSegmentLen) {
		return fmt.Errorf("%w: invalid app_id or session_id for offload cleanup", ErrInvalidInput)
	}

	// 强制以 "/" 结尾，确保清理 s1 时绝不会误伤同前缀的 s10。
	physPrefix := r.objectKey(appID+"/"+sessionID) + "/"
	pageSize := r.listPageSize
	if pageSize <= 0 {
		pageSize = defaultOffloadListPageSize
	}
	batchSize := r.deleteBatchSize
	if batchSize <= 0 || batchSize > maxOffloadDeleteBatchSize {
		batchSize = maxOffloadDeleteBatchSize
	}

	var token string
	for {
		listCtx, cancelList := r.withRequestTimeout(ctx)
		page, err := r.client.ListKeysPage(listCtx, physPrefix, token, pageSize)
		cancelList()
		if err != nil {
			return err
		}

		for start := 0; start < len(page.Keys); start += batchSize {
			end := min(start+batchSize, len(page.Keys))
			delCtx, cancelDel := r.withRequestTimeout(ctx)
			err := r.client.DeleteKeys(delCtx, page.Keys[start:end])
			cancelDel()
			if err != nil {
				return err
			}
		}

		if !page.IsTruncated {
			return nil
		}
		if page.NextContinuationToken == "" || page.NextContinuationToken == token {
			return fmt.Errorf("storage: list keys pagination stalled for prefix %q", physPrefix)
		}
		token = page.NextContinuationToken
	}
}

func (r *OffloadRepo) objectKey(logicalRef string) string {
	if r.prefix == "" {
		return logicalRef
	}
	return r.prefix + "/" + logicalRef
}

func (r *OffloadRepo) withRequestTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return withFallbackTimeout(ctx, r.requestTimeout)
}

// withFallbackTimeout 在上层 ctx 未设置更短 deadline 时补齐兜底请求超时。
func withFallbackTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultOffloadRequestTimeout
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// hasMoreBytes 在 LimitedReader 耗尽后向底层流探测 1 字节，精确区分“恰好到达上限”与“仍有剩余字节”。
func hasMoreBytes(r io.Reader) (bool, error) {
	var probe [1]byte
	n, err := r.Read(probe[:])
	if n > 0 {
		return true, nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return false, nil
	}
	return false, err
}

func (r *OffloadRepo) effectiveMaxObjectBytes() int64 {
	if r.maxObjectBytes > 0 {
		return r.maxObjectBytes
	}
	return defaultOffloadMaxObjectBytes
}

func (r *OffloadRepo) effectiveMaxScanBytes() int64 {
	if r.maxScanBytes > 0 {
		return r.maxScanBytes
	}
	return defaultOffloadMaxObjectBytes
}

func (r *OffloadRepo) effectiveMaxLineBytes() int {
	if r.maxLineBytes > 0 {
		return r.maxLineBytes
	}
	return defaultOffloadMaxLineBytes
}

type scopedOffloadStore struct {
	repo      *OffloadRepo
	appID     string
	sessionID string
}

var (
	_ session.OffloadStore     = (*scopedOffloadStore)(nil)
	_ session.OffloadSearcher  = (*scopedOffloadStore)(nil)
	_ session.OffloadRawReader = (*scopedOffloadStore)(nil)
)

func (s *scopedOffloadStore) checkScope() error {
	if s.repo == nil || s.repo.client == nil {
		return ErrOffloadAccessDenied
	}
	if !isSafeKeySegment(s.appID, maxOffloadScopeSegmentLen) || !isSafeKeySegment(s.sessionID, maxOffloadScopeSegmentLen) {
		return ErrOffloadAccessDenied
	}
	return nil
}

// resolveLogicalRef 执行单一白名单校验，确保 ref 严格满足 <app_id>/<session_id>/<safe_segment> 并映射为物理键。
func (s *scopedOffloadStore) resolveLogicalRef(ref string) (string, error) {
	if err := s.checkScope(); err != nil {
		return "", err
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", fmt.Errorf("%w: empty offload ref", ErrOffloadAccessDenied)
	}
	expectedPrefix := s.appID + "/" + s.sessionID + "/"
	if !strings.HasPrefix(ref, expectedPrefix) {
		return "", fmt.Errorf("%w: ref %q does not match session prefix", ErrOffloadAccessDenied, ref)
	}
	toolSeg := strings.TrimPrefix(ref, expectedPrefix)
	if !isSafeKeySegment(toolSeg, maxOffloadRefSegmentLen) {
		return "", fmt.Errorf("%w: invalid offload object segment in %q", ErrOffloadAccessDenied, ref)
	}
	return s.repo.objectKey(ref), nil
}

func (s *scopedOffloadStore) Save(ctx context.Context, sessionID, toolCallID, content string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.checkScope(); err != nil {
		return "", err
	}
	if sessionID != "" && sessionID != s.sessionID {
		return "", fmt.Errorf("%w: session_id %q does not match bound session", ErrOffloadAccessDenied, sessionID)
	}

	maxBytes := s.repo.effectiveMaxObjectBytes()
	if int64(len(content)) > maxBytes {
		return "", fmt.Errorf("%w: content size %d exceeds %d bytes", ErrOffloadTooLarge, len(content), maxBytes)
	}

	toolSeg := sanitizeToolCallID(toolCallID)
	logicalRef := s.appID + "/" + s.sessionID + "/" + toolSeg
	physKey := s.repo.objectKey(logicalRef)

	opCtx, cancel := s.repo.withRequestTimeout(ctx)
	defer cancel()
	if err := s.repo.client.PutObject(opCtx, physKey, strings.NewReader(content), int64(len(content))); err != nil {
		return "", err
	}
	return logicalRef, nil
}

func (s *scopedOffloadStore) Read(ctx context.Context, ref string, offset, limit int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	physKey, err := s.resolveLogicalRef(ref)
	if err != nil {
		return "", err
	}

	if offset <= 0 {
		offset = 1
	}
	if limit <= 0 {
		limit = defaultOffloadReadLimit
	}
	if limit > maxOffloadReadLimit {
		limit = maxOffloadReadLimit
	}

	opCtx, cancel := s.repo.withRequestTimeout(ctx)
	defer cancel()
	rc, err := s.repo.client.GetObject(opCtx, physKey)
	if err != nil {
		return "", err
	}
	defer func() { _ = rc.Close() }()

	maxScanBytes := s.repo.effectiveMaxScanBytes()
	maxLineBytes := s.repo.effectiveMaxLineBytes()
	lr := &io.LimitedReader{R: rc, N: maxScanBytes}
	br := bufio.NewReaderSize(lr, readStreamBufBytes)

	// 流式跳过前 offset-1 行，不缓存历史行避免大对象内存膨胀；同时受 maxScanBytes 保护避免极大 offset 拖垮带宽。
	lineNo := 0
	for lineNo < offset-1 {
		_, _, eof, rerr := readBoundedLine(br, maxLineBytes)
		if rerr != nil {
			return "", rerr
		}
		if eof {
			if lr.N == 0 {
				more, perr := hasMoreBytes(rc)
				if perr != nil {
					return "", perr
				}
				if more {
					return "", fmt.Errorf("%w: offset %d exceeds %d-byte scan limit", ErrOffloadTooLarge, offset, maxScanBytes)
				}
			}
			return fmt.Sprintf("[lines out of range: requested offset=%d, total_lines=%d]", offset, lineNo), nil
		}
		lineNo++
	}

	var body strings.Builder
	bodyRunes := 0
	actualEnd := offset - 1
	hitBudget := false
	hitEOF := false
	hasUnreadLine := false

	for i := 0; i < limit; i++ {
		line, lineTrunc, eof, rerr := readBoundedLine(br, maxLineBytes)
		if rerr != nil {
			return "", rerr
		}
		if eof {
			hitEOF = true
			break
		}
		lineNo++
		if lineTrunc {
			line += "...(line truncated)"
		}
		ok, budgetTrunc := appendBudgetedLine(&body, &bodyRunes, offloadReadBodyBudget, line, i == 0)
		if ok {
			actualEnd = lineNo
		} else {
			// 当前行已读出但因字符预算耗尽未写入，下一页须从该行继续。
			hasUnreadLine = true
		}
		if budgetTrunc {
			hitBudget = true
			break
		}
	}

	if actualEnd < offset {
		return fmt.Sprintf("[lines out of range: requested offset=%d, total_lines=%d]", offset, lineNo), nil
	}

	// 早停探测：先检查 bufio 缓冲与受限流，若恰耗尽 maxScanBytes 则向底层流探测 1 字节。
	hasMore := hasUnreadLine
	if !hasMore && !hitEOF {
		_, peekErr := br.Peek(1)
		switch {
		case peekErr == nil:
			hasMore = true
		case errors.Is(peekErr, io.EOF):
			hitEOF = true
		default:
			return "", peekErr
		}
	}
	if !hasMore && hitEOF && lr.N == 0 {
		more, perr := hasMoreBytes(rc)
		if perr != nil {
			return "", perr
		}
		hasMore = more
	}

	if hasMore {
		header := fmt.Sprintf("[lines %d-%d]", offset, actualEnd)
		return fmt.Sprintf("%s\n%s\n...[more lines available; use next_offset=%d]", header, body.String(), actualEnd+1), nil
	}
	header := fmt.Sprintf("[lines %d-%d of %d]", offset, actualEnd, actualEnd)
	if hitBudget {
		return fmt.Sprintf("%s\n%s\n...[final line truncated at char limit; no further lines]", header, body.String()), nil
	}
	return fmt.Sprintf("%s\n%s", header, body.String()), nil
}

func (s *scopedOffloadStore) Search(ctx context.Context, ref, pattern string, maxMatches int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	physKey, err := s.resolveLogicalRef(ref)
	if err != nil {
		return "", err
	}
	pattern = strings.TrimSpace(pattern)
	if pattern == "" {
		return "", fmt.Errorf("storage: empty search pattern")
	}
	if len(pattern) > maxOffloadSearchPatternBytes {
		return "", fmt.Errorf("storage: search pattern exceeds %d bytes", maxOffloadSearchPatternBytes)
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return "", fmt.Errorf("storage: invalid search pattern: %w", err)
	}

	if maxMatches <= 0 {
		maxMatches = defaultOffloadSearchLimit
	}
	if maxMatches > maxOffloadSearchLimit {
		maxMatches = maxOffloadSearchLimit
	}

	opCtx, cancel := s.repo.withRequestTimeout(ctx)
	defer cancel()
	rc, err := s.repo.client.GetObject(opCtx, physKey)
	if err != nil {
		return "", err
	}
	defer func() { _ = rc.Close() }()

	maxScanBytes := s.repo.effectiveMaxScanBytes()
	maxLineBytes := s.repo.effectiveMaxLineBytes()
	// 严格限制向底层拉取最多 maxScanBytes 字节；排空 bufio 缓冲后仅在 lr.N==0 时探测 1 字节判断是否截断，
	// 避免 bufio 预读耗尽 lr.N 时提前跳出而漏扫缓冲区内最多 16 KiB 有效行。
	lr := &io.LimitedReader{R: rc, N: maxScanBytes}
	br := bufio.NewReaderSize(lr, searchStreamBufBytes)

	var body strings.Builder
	bodyRunes := 0
	lineNo := 0
	matched := 0
	stoppedEarly := false
	hitBudget := false
	scanTruncated := false

	for {
		line, lineTrunc, eof, rerr := readBoundedLine(br, maxLineBytes)
		if rerr != nil {
			return "", rerr
		}
		if eof {
			if lr.N == 0 {
				more, perr := hasMoreBytes(rc)
				if perr != nil {
					return "", perr
				}
				scanTruncated = more
			}
			break
		}
		lineNo++

		if re.MatchString(line) {
			display := line
			if lineTrunc {
				display += "...(line truncated)"
			}
			entry := fmt.Sprintf("L%d: %s", lineNo, display)
			ok, budgetTrunc := appendBudgetedLine(&body, &bodyRunes, offloadReadBodyBudget, entry, matched == 0)
			if ok {
				matched++
			}
			if budgetTrunc {
				hitBudget = true
				stoppedEarly = true
				break
			}
			if matched >= maxMatches {
				_, peekErr := br.Peek(1)
				switch {
				case peekErr == nil:
					stoppedEarly = true
				case errors.Is(peekErr, io.EOF):
					if lr.N == 0 {
						more, perr := hasMoreBytes(rc)
						if perr != nil {
							return "", perr
						}
						stoppedEarly = more
					}
				default:
					return "", peekErr
				}
				break
			}
		}
	}

	if matched == 0 {
		if scanTruncated {
			return fmt.Sprintf(
				"[no matches found for pattern %q within first %d bytes (%d lines scanned)]\n...[scan truncated at byte limit; use stage_offload for full processing]",
				pattern, maxScanBytes, lineNo,
			), nil
		}
		return fmt.Sprintf("[no matches found for pattern %q in %d lines]", pattern, lineNo), nil
	}

	if scanTruncated {
		header := fmt.Sprintf("[matches 1-%d for pattern %q in first %d lines]", matched, pattern, lineNo)
		return fmt.Sprintf("%s\n%s\n...[scan truncated at byte limit; refine pattern or use stage_offload for full processing]", header, body.String()), nil
	}
	if stoppedEarly || hitBudget {
		header := fmt.Sprintf("[matches 1-%d for pattern %q in first %d lines]", matched, pattern, lineNo)
		return fmt.Sprintf("%s\n%s\n...[more matches may exist; refine pattern or increase max_matches]", header, body.String()), nil
	}
	header := fmt.Sprintf("[matches 1-%d of %d for pattern %q in %d lines]", matched, matched, pattern, lineNo)
	return fmt.Sprintf("%s\n%s", header, body.String()), nil
}

func (s *scopedOffloadStore) ReadRaw(ctx context.Context, ref string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	physKey, err := s.resolveLogicalRef(ref)
	if err != nil {
		return nil, err
	}

	opCtx, cancel := s.repo.withRequestTimeout(ctx)
	defer cancel()
	rc, err := s.repo.client.GetObject(opCtx, physKey)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()

	maxBytes := s.repo.effectiveMaxObjectBytes()
	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: object %q exceeds %d bytes", ErrOffloadTooLarge, ref, maxBytes)
	}
	return data, nil
}

func isSafeKeySegment(seg string, maxLen int) bool {
	if seg == "" || len(seg) > maxLen || seg == "." || seg == ".." {
		return false
	}
	for i := 0; i < len(seg); i++ {
		if !isSafeKeyChar(seg[i]) {
			return false
		}
	}
	return true
}

func isSafeKeyChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '.' || ch == '_' || ch == '-'
}

// sanitizeToolCallID 将外部大模型返回的 tool_call_id 规范化为安全单段；
// 原值已合法则原样保留，否则清洗并附加原始值短 SHA-256 后缀避免不同 ID 清洗后冲突覆盖。
func sanitizeToolCallID(toolCallID string) string {
	if isSafeKeySegment(toolCallID, maxOffloadToolSegmentLen) {
		return toolCallID
	}
	if strings.TrimSpace(toolCallID) == "" {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err == nil {
			return "tool_" + hex.EncodeToString(rnd[:])
		}
		return fmt.Sprintf("tool_%016x", offloadRandFallbackSeq.Add(1))
	}

	var b strings.Builder
	b.Grow(min(len(toolCallID), 96))
	for i := 0; i < len(toolCallID) && b.Len() < 96; i++ {
		ch := toolCallID[i]
		if isSafeKeyChar(ch) {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	cleaned := strings.Trim(b.String(), "_")
	if cleaned == "" || cleaned == "." || cleaned == ".." {
		cleaned = "tool"
	}
	sum := sha256.Sum256([]byte(toolCallID))
	return cleaned + "_h" + hex.EncodeToString(sum[:8])
}

// readBoundedLine 从 bufio.Reader 流式读取单行（不含末尾 '\n'），最多保留 maxLineBytes 字节并在 UTF-8 边界截断，
// 超出部分直接丢弃直至下一个 '\n' 或 EOF，确保单行内存占用有硬上限。
func readBoundedLine(br *bufio.Reader, maxLineBytes int) (line string, truncated bool, eof bool, err error) {
	var buf []byte
	for {
		frag, rerr := br.ReadSlice('\n')
		hasNL := rerr == nil
		if hasNL && len(frag) > 0 && frag[len(frag)-1] == '\n' {
			frag = frag[:len(frag)-1]
		}
		if len(frag) > 0 && !truncated {
			remain := maxLineBytes - len(buf)
			if len(frag) <= remain {
				buf = append(buf, frag...)
			} else {
				if remain > 0 {
					buf = append(buf, frag[:remain]...)
				}
				truncated = true
			}
		}
		switch {
		case rerr == nil:
			if truncated {
				buf = trimInvalidUTF8Tail(buf)
			}
			return string(buf), truncated, false, nil
		case errors.Is(rerr, bufio.ErrBufferFull):
			continue
		case errors.Is(rerr, io.EOF):
			if len(buf) == 0 && !truncated {
				return "", false, true, nil
			}
			if truncated {
				buf = trimInvalidUTF8Tail(buf)
			}
			return string(buf), truncated, false, nil
		default:
			return "", false, false, rerr
		}
	}
}

// trimInvalidUTF8Tail 移除按字节截断后残留在末尾的不完整 UTF-8 字节序列（最多 3 字节）。
func trimInvalidUTF8Tail(b []byte) []byte {
	for cut := 1; cut <= 3 && cut <= len(b); cut++ {
		start := len(b) - cut
		if utf8.RuneStart(b[start]) {
			if utf8.FullRune(b[start:]) {
				return b
			}
			return b[:start]
		}
	}
	return b
}

// appendBudgetedLine 在字符预算内向 body 追加一行，返回是否写入（ok）及是否触发字符上限截断（truncated）。
func appendBudgetedLine(body *strings.Builder, bodyRunes *int, budget int, line string, first bool) (ok, truncated bool) {
	remaining := budget - *bodyRunes
	if !first {
		remaining-- // 预留换行符
	}
	if remaining <= 0 {
		return false, true
	}
	runes := []rune(line)
	if len(runes) > remaining {
		if !first {
			body.WriteByte('\n')
			*bodyRunes++
		}
		body.WriteString(string(runes[:remaining]))
		body.WriteString("...(line truncated)")
		*bodyRunes += remaining + len("...(line truncated)")
		return true, true
	}
	if !first {
		body.WriteByte('\n')
		*bodyRunes++
	}
	body.WriteString(line)
	*bodyRunes += len(runes)
	return true, false
}
