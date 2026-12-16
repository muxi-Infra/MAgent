package jsonl

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// CurrentVersion 是当前 JSONL 会话文件格式版本号。
const CurrentVersion = 1

var (
	errNilEntry     = errors.New("jsonl: entry is nil")
	errEmptyEntryID = errors.New("jsonl: entry id is empty")
	errDuplicateID  = errors.New("jsonl: duplicate entry id")
	errClosed       = errors.New("jsonl: store closed")
)

// 进程内路径互斥表，防止同一进程内重复打开同一会话文件。
var (
	activePathsMu sync.Mutex
	activePaths   = make(map[string]struct{})
)

func acquirePath(absPath string) error {
	activePathsMu.Lock()
	defer activePathsMu.Unlock()
	if _, exists := activePaths[absPath]; exists {
		return store.ErrLocked
	}
	activePaths[absPath] = struct{}{}
	return nil
}

func releasePath(absPath string) {
	activePathsMu.Lock()
	defer activePathsMu.Unlock()
	delete(activePaths, absPath)
}

// Options 配置 JSONL 持久化行为。零值采用安全默认：启用 Sync、不恢复截断尾部。
type Options struct {
	NoSync               bool // 显式禁用 Sync（吞吐优先场景）
	RecoverTruncatedTail bool // 默认 false：Open 时遇到不完整末行截断恢复
}

func (o Options) syncEnabled() bool {
	return !o.NoSync
}

// Store 是基于 append-only JSONL 文件的 store.Store 实现。
type Store struct {
	mu            sync.RWMutex
	absPath       string
	file          *os.File
	header        store.SessionHeader
	entries       []store.Entry
	byID          map[store.EntryID]int
	children      map[store.EntryID][]store.EntryID
	leafID        store.EntryID
	hasLeaf       bool
	closed        bool
	syncEnabled   bool
	recoveredTail bool
}

// RecoveredTail 报告 Open 时是否发生过尾部半行截断恢复。
func (s *Store) RecoveredTail() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.recoveredTail
}

// Create 创建新的 JSONL 会话文件并写入首行 SessionHeader。
// 若目标文件已存在，则返回错误；若版本不受支持，返回 store.ErrUnsupportedVersion。
func Create(ctx context.Context, path string, header store.SessionHeader) (*Store, error) {
	return CreateWithOptions(ctx, path, header, Options{})
}

// CreateWithOptions 创建新的 JSONL 会话文件，支持配置写入同步策略。
func CreateWithOptions(ctx context.Context, path string, header store.SessionHeader, opts Options) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if header.Version == 0 {
		header.Version = CurrentVersion
	}
	if header.Version != CurrentVersion {
		return nil, store.ErrUnsupportedVersion
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := acquirePath(absPath); err != nil {
		return nil, err
	}

	cleanupPath := true
	defer func() {
		if cleanupPath {
			releasePath(absPath)
		}
	}()

	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return nil, err
	}

	f, err := os.OpenFile(absPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	cleanupFile := true
	defer func() {
		if cleanupFile {
			_ = f.Close()
		}
	}()

	if err := lockFile(f); err != nil {
		return nil, err
	}

	line, err := json.Marshal(header)
	if err != nil {
		_ = unlockFile(f)
		return nil, err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = unlockFile(f)
		return nil, err
	}
	if opts.syncEnabled() {
		if err := f.Sync(); err != nil {
			_ = unlockFile(f)
			return nil, err
		}
	}

	cleanupFile = false
	cleanupPath = false
	return &Store{
		absPath:     absPath,
		file:        f,
		header:      header,
		byID:        make(map[store.EntryID]int),
		children:    make(map[store.EntryID][]store.EntryID),
		syncEnabled: opts.syncEnabled(),
	}, nil
}

// Open 打开已存在的 JSONL 会话文件，校验文件锁、版本与全部历史记录并构建内存索引。
func Open(ctx context.Context, path string) (*Store, error) {
	return OpenWithOptions(ctx, path, Options{})
}

// OpenWithOptions 打开已存在的 JSONL 会话文件，支持配置尾部半行恢复。
func OpenWithOptions(ctx context.Context, path string, opts Options) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := acquirePath(absPath); err != nil {
		return nil, err
	}

	cleanupPath := true
	defer func() {
		if cleanupPath {
			releasePath(absPath)
		}
	}()

	f, err := os.OpenFile(absPath, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	cleanupFile := true
	defer func() {
		if cleanupFile {
			_ = f.Close()
		}
	}()

	if err := lockFile(f); err != nil {
		return nil, err
	}

	s := &Store{
		absPath:     absPath,
		file:        f,
		byID:        make(map[store.EntryID]int),
		children:    make(map[store.EntryID][]store.EntryID),
		syncEnabled: opts.syncEnabled(),
	}

	if opts.RecoverTruncatedTail {
		recovered, err := recoverTruncatedTail(f)
		if err != nil {
			_ = unlockFile(f)
			return nil, err
		}
		s.recoveredTail = recovered
	}
	if err := s.load(ctx); err != nil {
		_ = unlockFile(f)
		return nil, err
	}

	cleanupFile = false
	cleanupPath = false
	return s, nil
}

// recoverTruncatedTail 在文件末字节不是换行时截断到最后一个完整换行。
func recoverTruncatedTail(f *os.File) (bool, error) {
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	size := info.Size()
	if size == 0 {
		return false, nil
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, size-1); err != nil {
		return false, err
	}
	if last[0] == '\n' {
		return false, nil
	}
	const chunkSize int64 = 64 * 1024
	buf := make([]byte, min(size, chunkSize))
	foundNewline := false
	newSize := int64(0)
	// 从文件末尾按固定块逆向扫描最后一个换行符，避免为大文件分配全量内存。
	for pos := size; pos > 0; {
		step := min(pos, chunkSize)
		offset := pos - step
		if _, err := f.ReadAt(buf[:step], offset); err != nil {
			return false, err
		}
		if idx := bytes.LastIndexByte(buf[:step], '\n'); idx >= 0 {
			newSize = offset + int64(idx+1)
			foundNewline = true
			break
		}
		pos = offset
	}
	// 连首行 Header 都不完整时不截断，保留损坏现场供上层诊断。
	if !foundNewline {
		return false, nil
	}
	if err := f.Truncate(newSize); err != nil {
		return false, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	return true, nil
}

func appendRecord(f *os.File, data []byte, syncEnabled bool) error {
	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	line := append(append([]byte(nil), data...), '\n')
	if _, err := f.Write(line); err != nil {
		_ = f.Truncate(offset)
		_, _ = f.Seek(0, io.SeekEnd)
		return err
	}
	if syncEnabled {
		if err := f.Sync(); err != nil {
			_ = f.Truncate(offset)
			_, _ = f.Seek(0, io.SeekEnd)
			return err
		}
	}
	return nil
}

func (s *Store) load(ctx context.Context) error {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(s.file)
	lineNum := 0

	// 第 1 行必须是 SessionHeader
	firstLine, err := readLine(reader)
	if err != nil {
		if errors.Is(err, io.EOF) && len(firstLine) == 0 {
			return &store.CorruptSessionError{Line: 1, Err: errors.New("empty session file")}
		}
		if !errors.Is(err, io.EOF) {
			return err
		}
	}
	lineNum = 1
	if err := json.Unmarshal(firstLine, &s.header); err != nil {
		return &store.CorruptSessionError{Line: lineNum, Err: err}
	}
	if s.header.Version != CurrentVersion {
		return store.ErrUnsupportedVersion
	}

	// 逐行读取后续记录
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, readErr := readLine(reader)
		if errors.Is(readErr, io.EOF) && len(line) == 0 {
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		lineNum++
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			return &store.CorruptSessionError{Line: lineNum, Err: errors.New("blank line")}
		}

		if err := s.parseAndIndexLine(trimmed, lineNum); err != nil {
			return err
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	// 定位到文件末尾，准备后续追加写入
	if _, err := s.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if len(line) > 0 {
		line = bytes.TrimRight(line, "\r\n")
	}
	return line, err
}

func (s *Store) parseAndIndexLine(data []byte, lineNum int) error {
	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return &store.CorruptSessionError{Line: lineNum, Err: err}
	}
	if probe.Type == "" {
		return &store.CorruptSessionError{Line: lineNum, Err: errors.New("missing type field")}
	}

	if probe.Type == store.RecordTypeLeaf {
		var lr store.LeafRecord
		if err := json.Unmarshal(data, &lr); err != nil {
			return &store.CorruptSessionError{Line: lineNum, Err: err}
		}
		if lr.LeafID == "" {
			return &store.CorruptSessionError{Line: lineNum, Err: errors.New("leafId is empty")}
		}
		if _, ok := s.byID[lr.LeafID]; !ok {
			return &store.CorruptSessionError{Line: lineNum, Err: fmt.Errorf("leafId %q not found", lr.LeafID)}
		}
		s.leafID = lr.LeafID
		s.hasLeaf = true
		return nil
	}

	entry, err := unmarshalEntry(store.EntryType(probe.Type), data)
	if err != nil {
		return &store.CorruptSessionError{Line: lineNum, Err: err}
	}
	base := entry.Base()
	if base.ID == "" {
		return &store.CorruptSessionError{Line: lineNum, Err: errEmptyEntryID}
	}
	if _, exists := s.byID[base.ID]; exists {
		return &store.CorruptSessionError{Line: lineNum, Err: fmt.Errorf("%w: %s", errDuplicateID, base.ID)}
	}
	if base.ParentID != "" {
		if _, ok := s.byID[base.ParentID]; !ok {
			return &store.CorruptSessionError{Line: lineNum, Err: fmt.Errorf("%w: parent %s", store.ErrNoEntry, base.ParentID)}
		}
	}
	s.indexEntry(entry)
	return nil
}

func (s *Store) indexEntry(entry store.Entry) {
	base := entry.Base()
	s.byID[base.ID] = len(s.entries)
	s.entries = append(s.entries, entry)
	if base.ParentID != "" {
		s.children[base.ParentID] = append(s.children[base.ParentID], base.ID)
	}
	s.leafID = base.ID
	s.hasLeaf = true
}

// Header 返回会话头部元信息。
func (s *Store) Header(ctx context.Context) (store.SessionHeader, error) {
	if err := ctx.Err(); err != nil {
		return store.SessionHeader{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return store.SessionHeader{}, errClosed
	}
	return s.header, nil
}

// Append 将一条新的会话条目追加写入 JSONL 文件并更新内存索引。
func (s *Store) Append(ctx context.Context, entry store.Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if entry == nil {
		return errNilEntry
	}
	base := entry.Base()
	if base.ID == "" {
		return errEmptyEntryID
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	if _, exists := s.byID[base.ID]; exists {
		return fmt.Errorf("%w: %s", errDuplicateID, base.ID)
	}
	if base.ParentID != "" {
		if _, ok := s.byID[base.ParentID]; !ok {
			return fmt.Errorf("%w: parent %s", store.ErrNoEntry, base.ParentID)
		}
	}

	data, err := marshalEntry(entry)
	if err != nil {
		return err
	}
	if err := appendRecord(s.file, data, s.syncEnabled); err != nil {
		return err
	}

	s.indexEntry(entry)
	return nil
}

// Get 按 EntryID 查询单个条目，不存在时返回 store.ErrNoEntry。
func (s *Store) Get(ctx context.Context, id store.EntryID) (store.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	idx, ok := s.byID[id]
	if !ok {
		return nil, store.ErrNoEntry
	}
	return s.entries[idx], nil
}

// Entries 按全局追加顺序返回 since 之后的增量条目；since 为空时返回全部条目。
func (s *Store) Entries(ctx context.Context, since store.EntryID) ([]store.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errClosed
	}

	start := 0
	if since != "" {
		idx, ok := s.byID[since]
		if !ok {
			return nil, store.ErrNoEntry
		}
		start = idx + 1
	}

	if start >= len(s.entries) {
		return nil, nil
	}
	out := make([]store.Entry, len(s.entries)-start)
	copy(out, s.entries[start:])
	return out, nil
}

// Leaf 返回当前激活分支的末端条目 ID。
func (s *Store) Leaf(ctx context.Context) (store.EntryID, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return "", false, errClosed
	}
	return s.leafID, s.hasLeaf, nil
}

// SetLeaf 追加一条 LeafRecord 以切换当前激活分支指针。
func (s *Store) SetLeaf(ctx context.Context, id store.EntryID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	if _, ok := s.byID[id]; !ok {
		return store.ErrNoEntry
	}

	rec := store.LeafRecord{
		Type:   store.RecordTypeLeaf,
		LeafID: id,
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := appendRecord(s.file, data, s.syncEnabled); err != nil {
		return err
	}

	s.leafID = id
	s.hasLeaf = true
	return nil
}

// Children 返回指定条目下的直接子节点 ID 列表。
func (s *Store) Children(ctx context.Context, id store.EntryID) ([]store.EntryID, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	if _, ok := s.byID[id]; !ok {
		return nil, store.ErrNoEntry
	}
	src := s.children[id]
	if len(src) == 0 {
		return nil, nil
	}
	out := make([]store.EntryID, len(src))
	copy(out, src)
	return out, nil
}

// Close 幂等关闭存储并释放文件锁。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	releasePath(s.absPath)
	if s.file == nil {
		return nil
	}
	unlockErr := unlockFile(s.file)
	closeErr := s.file.Close()
	if closeErr != nil {
		return closeErr
	}
	return unlockErr
}

func marshalEntry(entry store.Entry) ([]byte, error) {
	switch e := entry.(type) {
	case *store.MessageEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.MessageEntry
		}{Type: store.EntryTypeMessage, MessageEntry: e})
	case *store.CompactionEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.CompactionEntry
		}{Type: store.EntryTypeCompaction, CompactionEntry: e})
	case *store.BranchSummaryEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.BranchSummaryEntry
		}{Type: store.EntryTypeBranchSummary, BranchSummaryEntry: e})
	case *store.CustomMessageEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.CustomMessageEntry
		}{Type: store.EntryTypeCustomMessage, CustomMessageEntry: e})
	case *store.ModelChangeEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.ModelChangeEntry
		}{Type: store.EntryTypeModelChange, ModelChangeEntry: e})
	case *store.ThinkingLevelChangeEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.ThinkingLevelChangeEntry
		}{Type: store.EntryTypeThinkingLevelChange, ThinkingLevelChangeEntry: e})
	case *store.SessionInfoEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.SessionInfoEntry
		}{Type: store.EntryTypeSessionInfo, SessionInfoEntry: e})
	case *store.LabelEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.LabelEntry
		}{Type: store.EntryTypeLabel, LabelEntry: e})
	case *store.CustomEntry:
		return json.Marshal(struct {
			Type store.EntryType `json:"type"`
			*store.CustomEntry
		}{Type: store.EntryTypeCustom, CustomEntry: e})
	default:
		return nil, fmt.Errorf("jsonl: unsupported entry type %T", entry)
	}
}

func unmarshalEntry(typ store.EntryType, data []byte) (store.Entry, error) {
	switch typ {
	case store.EntryTypeMessage:
		var e store.MessageEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeCompaction:
		var e store.CompactionEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeBranchSummary:
		var e store.BranchSummaryEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeCustomMessage:
		var wire struct {
			store.BaseEntry
			CustomType string          `json:"customType"`
			Content    ai.Contents     `json:"content"`
			Display    bool            `json:"display"`
			Details    json.RawMessage `json:"details,omitempty"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			return nil, err
		}
		return &store.CustomMessageEntry{
			BaseEntry:  wire.BaseEntry,
			CustomType: wire.CustomType,
			Content:    wire.Content,
			Display:    wire.Display,
			Details:    wire.Details,
		}, nil
	case store.EntryTypeModelChange:
		var e store.ModelChangeEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeThinkingLevelChange:
		var e store.ThinkingLevelChangeEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeSessionInfo:
		var e store.SessionInfoEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeLabel:
		var e store.LabelEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	case store.EntryTypeCustom:
		var e store.CustomEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return &e, nil
	default:
		return nil, fmt.Errorf("unknown entry type %q", typ)
	}
}
