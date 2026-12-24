// Package storage 定义中台 4 张平台表的结构与持久化契约。
package storage

import (
	"context"
	_ "embed"
	"time"
)

//go:embed schema.sql
var PlatformSchemaSQL string

// AppStatus 表示业务线启用状态。
type AppStatus string

const (
	AppStatusActive   AppStatus = "active"
	AppStatusDisabled AppStatus = "disabled"
)

// ConfigMode 表示业务配置存储模式。
type ConfigMode string

const (
	ConfigModeInline ConfigMode = "inline"
	ConfigModeNacos  ConfigMode = "nacos"
)

// SessionStatus 表示业务会话归档状态。
type SessionStatus string

const (
	SessionStatusActive   SessionStatus = "active"
	SessionStatusArchived SessionStatus = "archived"
)

// App 对应 platform_apps 表。
type App struct {
	AppID              string
	Name               string
	TokenHash          string
	AllowedModels      []string
	AllowedNacosGroups []string
	ActiveConfigID     *int64
	MaxQPS             int
	DailyTokenLimit    int64
	Status             AppStatus
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// AppConfig 对应 platform_app_configs 表（可空列使用 *string 对应 SQL NULL）。
type AppConfig struct {
	ID             int64
	AppID          string
	Name           string
	ConfigMode     ConfigMode
	ConfigYAML     *string
	NacosNamespace *string
	NacosGroup     *string
	NacosDataID    *string
	CreatedAt      time.Time
}

// SessionRecord 对应 platform_sessions 表。
type SessionRecord struct {
	SessionID string
	AppID     string
	UserID    string
	AgentID   string
	Title     string
	Status    SessionStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// UsageLog 对应 platform_usage_logs 表。
type UsageLog struct {
	ID           int64
	AppID        string
	UserID       string
	SessionID    string
	AgentID      string
	Model        string
	InputTokens  int
	OutputTokens int
	CacheTokens  int
	DurationMS   int64
	Status       string
	TraceID      string
	CreatedAt    time.Time
}

// PlatformStore 定义平台表的存储接口（待接入 MySQL 实现）。
type PlatformStore interface {
	Ping(ctx context.Context) error
}
