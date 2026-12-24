// Package config 加载 Agent 中台服务的基础配置。
package config

import (
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
)

const (
	defaultListenAddr      = ":8080"
	defaultShutdownTimeout = 30 * time.Second
)

// Config 描述中台进程启动所需的基础配置。
type Config struct {
	Server struct {
		Addr            string        `yaml:"addr"`
		ShutdownTimeout time.Duration `yaml:"shutdownTimeout"`
		AdminToken      string        `yaml:"adminToken"`
	} `yaml:"server"`
	MySQL struct {
		DSN string `yaml:"dsn"`
	} `yaml:"mysql"`
	Nacos struct {
		ServerAddr string `yaml:"serverAddr"`
	} `yaml:"nacos"`
	Limits struct {
		MaxTurns             int           `yaml:"maxTurns"`
		MaxToolCalls         int           `yaml:"maxToolCalls"`
		ApprovalTimeout      time.Duration `yaml:"approvalTimeout"`
		SSEHeartbeatInterval time.Duration `yaml:"sseHeartbeatInterval"`
	} `yaml:"limits"`
	DefaultProvider string `yaml:"defaultProvider"`
	DefaultModel    string `yaml:"defaultModel"`
}

// Default 返回带默认值的配置对象。
func Default() Config {
	var cfg Config
	cfg.ApplyDefaults()
	return cfg
}

// ApplyDefaults 回填未设置的默认配置项。
func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.Server.Addr) == "" {
		c.Server.Addr = defaultListenAddr
	}
	if c.Server.ShutdownTimeout <= 0 {
		c.Server.ShutdownTimeout = defaultShutdownTimeout
	}
}

// Load 从 YAML 文件读取基础配置并展开环境变量占位符。
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	expanded := os.ExpandEnv(string(raw))
	var cfg Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	return cfg, nil
}
