package storage

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/session"
)

var ErrOffloadAccessDenied = errors.New("storage: offload key escapes session scope")

// ObjectClient 定义面向 OSS 对象存储的最小外部客户端端口（生产 OSS 适配器与内存测试 fake 共用此接缝）。
type ObjectClient interface {
	PutObject(ctx context.Context, key string, body io.Reader, size int64) error
	GetObject(ctx context.Context, key string) (io.ReadCloser, error)
	ListKeys(ctx context.Context, prefix string) ([]string, error)
	DeleteKeys(ctx context.Context, keys []string) error
}

// OffloadService 对 registry 与 service 暴露的抽象接口（替代具体 *OffloadRepo 指针依赖）。
// 当 sessionID 为空时（例如 registry 用于让 Runtime 自省暴露 read_offload/grep_offload/stage_offload），
// 返回的 OffloadStore 必须以 fail-closed 拒绝所有读写调用；实际 Run 必须由 service 用具体 sessionID 覆盖。
type OffloadService interface {
	ForSession(appID, sessionID string) session.OffloadStore
	DeleteSession(ctx context.Context, appID, sessionID string) error
}

// OffloadRepo 将 OSS 逻辑键布局、跨租户前缀防越权、检索读取与会话清理收口为单个深模块。
type OffloadRepo struct {
	client ObjectClient
	prefix string
}

var _ OffloadService = (*OffloadRepo)(nil)

// NewOffloadRepo 构造 OSS 上下文卸载存储模块，拒绝 nil 客户端。
func NewOffloadRepo(client ObjectClient, prefix string) (*OffloadRepo, error) {
	if client == nil {
		return nil, ErrInvalidInput
	}
	return &OffloadRepo{
		client: client,
		prefix: strings.Trim(strings.TrimSpace(prefix), "/"),
	}, nil
}

// ForSession 返回绑定到指定 (appID, sessionID) 的 session.OffloadStore（同时实现 OffloadSearcher 与 OffloadRawReader）。
// 不变量：Save 生成纯逻辑键 <app_id>/<session_id>/<tool_call_id>；Read / Search / ReadRaw 硬校验 ref 必须匹配当前前缀。
func (r *OffloadRepo) ForSession(appID, sessionID string) session.OffloadStore {
	return &scopedOffloadStore{
		repo:      r,
		appID:     strings.TrimSpace(appID),
		sessionID: strings.TrimSpace(sessionID),
	}
}

// DeleteSession 清理指定会话下的全部 OSS 卸载对象（供归档会话调用）。
func (r *OffloadRepo) DeleteSession(ctx context.Context, _, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNotImplemented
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
	if s.repo == nil || s.appID == "" || s.sessionID == "" {
		return ErrOffloadAccessDenied
	}
	return nil
}

func (s *scopedOffloadStore) Save(ctx context.Context, _, _, _ string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.checkScope(); err != nil {
		return "", err
	}
	return "", ErrNotImplemented
}

func (s *scopedOffloadStore) Read(ctx context.Context, _ string, _, _ int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.checkScope(); err != nil {
		return "", err
	}
	return "", ErrNotImplemented
}

func (s *scopedOffloadStore) Search(ctx context.Context, _, _ string, _ int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.checkScope(); err != nil {
		return "", err
	}
	return "", ErrNotImplemented
}

func (s *scopedOffloadStore) ReadRaw(ctx context.Context, _ string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.checkScope(); err != nil {
		return nil, err
	}
	return nil, ErrNotImplemented
}
