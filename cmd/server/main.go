// Command server 启动 MAgent 多业务线 Agent 中台 HTTP/SSE 服务。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/registry"
)

const (
	nacosDSNEnvName       = "MAGENT_NACOS_DSN"
	nacosBootstrapTimeout = 10 * time.Second
)

type nacosConfigFetcher func(ctx context.Context, boot config.NacosBootstrapConfig) (string, error)

func main() {
	cfgPath := flag.String("config", "", "path to server YAML config file")
	autoMigrate := flag.Bool("auto-migrate", false, "automatically run MySQL schema migrations on startup")
	flag.Parse()

	gin.SetMode(gin.ReleaseMode)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()

	bootCtx, cancelBoot := context.WithTimeout(sigCtx, nacosBootstrapTimeout)
	cfg, source, err := loadServerConfig(bootCtx, *cfgPath, os.Getenv(nacosDSNEnvName), fetchNacosBootstrapConfig)
	cancelBoot()
	if err != nil {
		logger.Error("load config failed", "source", source, "error", err)
		os.Exit(1)
	}
	logger.Info("server config loaded", "source", source)

	if err := runServer(sigCtx, cfg, serverDeps{
		Logger:      logger,
		AutoMigrate: *autoMigrate,
	}); err != nil {
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}
}

// loadServerConfig 优先使用 MAGENT_NACOS_DSN 从 Nacos 拉取平台配置（失败直接 fail-fast，不静默回退本地文件）；
// 仅在未设置 MAGENT_NACOS_DSN 时读取 -config 指定的本地文件。
func loadServerConfig(ctx context.Context, cfgPath, nacosDSN string, fetcher nacosConfigFetcher) (config.Config, string, error) {
	if strings.TrimSpace(nacosDSN) != "" {
		boot, err := config.ParseNacosDSN(nacosDSN)
		if err != nil {
			return config.Config{}, "nacos", err
		}
		raw, err := fetcher(ctx, boot)
		if err != nil {
			return config.Config{}, "nacos", fmt.Errorf("fetch server config from nacos (%s/%s): %w", boot.Group, boot.DataID, err)
		}
		if strings.TrimSpace(raw) == "" {
			return config.Config{}, "nacos", fmt.Errorf("empty server config returned from nacos (%s/%s)", boot.Group, boot.DataID)
		}
		cfg, err := config.Parse([]byte(raw))
		if err != nil {
			return config.Config{}, "nacos", err
		}
		return cfg, fmt.Sprintf("nacos:%s/%s", boot.Group, boot.DataID), nil
	}

	if strings.TrimSpace(cfgPath) != "" {
		cfg, err := config.Load(cfgPath)
		if err != nil {
			return config.Config{}, "file", err
		}
		return cfg, fmt.Sprintf("file:%s", cfgPath), nil
	}

	return config.Default(), "default", nil
}

func fetchNacosBootstrapConfig(ctx context.Context, boot config.NacosBootstrapConfig) (string, error) {
	// 启动引导客户端仅拉取一次平台配置即关闭，避免与后续业务 NacosConfigClient 共享缓存目录或滞留连接。
	nacosCfg := boot.Nacos
	if strings.TrimSpace(nacosCfg.CacheDir) == "" {
		nacosCfg.CacheDir = filepath.Join(os.TempDir(), "magent-nacos-bootstrap")
	}
	client, err := registry.NewNacosConfigClient(nacosCfg)
	if err != nil {
		return "", err
	}
	defer client.Close()
	return client.GetConfig(ctx, nacosCfg.Namespace, boot.Group, boot.DataID)
}
