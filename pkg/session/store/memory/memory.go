// Package memory 提供进程内纯内存 store.Store 与 store.Factory 实现，供临时会话或测试跳过落盘。
package memory

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var (
	errStoreClosed   = errors.New("session: memory store closed")
	errNilEntry      = errors.New("session: nil entry")
	errEmptyEntryID  = errors.New("session: empty entry id")
	errDuplicateID   = errors.New("session: duplicate entry id")
	errEmptySessID   = errors.New("session: empty session id")
	errSessionExists = errors.New("session: session already exists")
)

type sessionData struct {
	mu       sync.RWMutex
	header   store.SessionHeader
	entries  []store.Entry
	byID     map[store.EntryID]int
	children map[store.EntryID][]store.EntryID
	leafID   store.EntryID
	hasLeaf  bool
}

func newSessionData(header store.SessionHeader) (*sessionData, error) {
	if header.Version == 0 {
		header.Version = store.CurrentVersion
	}
	if header.Version != store.CurrentVersion {
		return nil, store.ErrUnsupportedVersion
	}
	header.ID = strings.TrimSpace(header.ID)
	if header.ID == "" {
		return nil, errEmptySessID
	}
	return &sessionData{
		header:   header,
		byID:     make(map[store.EntryID]int),
		children: make(map[store.EntryID][]store.EntryID),
	}, nil
}

type factory struct {
	mu       sync.RWMutex
	sessions map[string]*sessionData
}

// NewFactory 返回进程内纯内存 store.Factory，支持同一工厂内多会话创建与重开。
func NewFactory() store.Factory {
	return &factory{
		sessions: make(map[string]*sessionData),
	}
}

func (f *factory) Create(ctx context.Context, header store.SessionHeader) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := newSessionData(header)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.sessions[header.ID]; exists {
		return nil, fmt.Errorf("%w: %s", errSessionExists, header.ID)
	}
	f.sessions[header.ID] = data
	return &memStore{data: data}, nil
}

func (f *factory) Open(ctx context.Context, sessionID string) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errEmptySessID
	}
	f.mu.RLock()
	data, ok := f.sessions[sessionID]
	f.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: session %s", store.ErrNoEntry, sessionID)
	}
	return &memStore{data: data}, nil
}

// New 创建独立的进程内纯内存 store.Store（不注册到任何全局 Factory，适合单轮 ephemeral 会话随用随弃）。
func New(header store.SessionHeader) (store.Store, error) {
	data, err := newSessionData(header)
	if err != nil {
		return nil, err
	}
	return &memStore{data: data}, nil
}

type memStore struct {
	mu     sync.RWMutex
	closed bool
	data   *sessionData
}

func (s *memStore) checkOpen(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return errStoreClosed
	}
	return nil
}

func (s *memStore) Header(ctx context.Context) (store.SessionHeader, error) {
	if err := s.checkOpen(ctx); err != nil {
		return store.SessionHeader{}, err
	}
	s.data.mu.RLock()
	defer s.data.mu.RUnlock()
	return s.data.header, nil
}

func (s *memStore) Append(ctx context.Context, entry store.Entry) error {
	if err := s.checkOpen(ctx); err != nil {
		return err
	}
	if entry == nil {
		return errNilEntry
	}
	cloned := store.CloneEntry(entry)
	base := cloned.Base()
	if base.ID == "" {
		return errEmptyEntryID
	}

	s.data.mu.Lock()
	defer s.data.mu.Unlock()
	if _, exists := s.data.byID[base.ID]; exists {
		return fmt.Errorf("%w: %s", errDuplicateID, base.ID)
	}
	if base.ParentID != "" {
		if _, ok := s.data.byID[base.ParentID]; !ok {
			return fmt.Errorf("%w: parent %s", store.ErrNoEntry, base.ParentID)
		}
	}
	idx := len(s.data.entries)
	s.data.entries = append(s.data.entries, cloned)
	s.data.byID[base.ID] = idx
	s.data.children[base.ParentID] = append(s.data.children[base.ParentID], base.ID)
	s.data.leafID = base.ID
	s.data.hasLeaf = true
	return nil
}

func (s *memStore) Get(ctx context.Context, id store.EntryID) (store.Entry, error) {
	if err := s.checkOpen(ctx); err != nil {
		return nil, err
	}
	s.data.mu.RLock()
	defer s.data.mu.RUnlock()
	idx, ok := s.data.byID[id]
	if !ok {
		return nil, store.ErrNoEntry
	}
	return store.CloneEntry(s.data.entries[idx]), nil
}

func (s *memStore) Entries(ctx context.Context, since store.EntryID) ([]store.Entry, error) {
	if err := s.checkOpen(ctx); err != nil {
		return nil, err
	}
	s.data.mu.RLock()
	defer s.data.mu.RUnlock()
	start := 0
	if since != "" {
		idx, ok := s.data.byID[since]
		if !ok {
			return nil, store.ErrNoEntry
		}
		start = idx + 1
	}
	if start >= len(s.data.entries) {
		return nil, nil
	}
	out := make([]store.Entry, 0, len(s.data.entries)-start)
	for _, e := range s.data.entries[start:] {
		out = append(out, store.CloneEntry(e))
	}
	return out, nil
}

func (s *memStore) Leaf(ctx context.Context) (store.EntryID, bool, error) {
	if err := s.checkOpen(ctx); err != nil {
		return "", false, err
	}
	s.data.mu.RLock()
	defer s.data.mu.RUnlock()
	return s.data.leafID, s.data.hasLeaf, nil
}

func (s *memStore) SetLeaf(ctx context.Context, id store.EntryID) error {
	if err := s.checkOpen(ctx); err != nil {
		return err
	}
	if id == "" {
		return store.ErrNoEntry
	}
	s.data.mu.Lock()
	defer s.data.mu.Unlock()
	if _, ok := s.data.byID[id]; !ok {
		return store.ErrNoEntry
	}
	s.data.leafID = id
	s.data.hasLeaf = true
	return nil
}

func (s *memStore) Children(ctx context.Context, id store.EntryID) ([]store.EntryID, error) {
	if err := s.checkOpen(ctx); err != nil {
		return nil, err
	}
	s.data.mu.RLock()
	defer s.data.mu.RUnlock()
	if id != "" {
		if _, ok := s.data.byID[id]; !ok {
			return nil, store.ErrNoEntry
		}
	}
	kids := s.data.children[id]
	if len(kids) == 0 {
		return nil, nil
	}
	out := make([]store.EntryID, len(kids))
	copy(out, kids)
	return out, nil
}

func (s *memStore) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}
