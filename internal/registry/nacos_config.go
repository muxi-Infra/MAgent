package registry

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"golang.org/x/sync/singleflight"

	"github.com/muxi-Infra/MAgent/internal/config"
)

const (
	defaultNacosHTTPPort = 8848
	nacosGRPCOffset      = 1000
)

// NacosConfigClient 基于 nacos-sdk-go/v2 实现 ConfigClient，按 namespace 懒初始化并复用独立 IConfigClient。
type NacosConfigClient struct {
	cfg           config.NacosConfig
	serverConfigs []constant.ServerConfig

	initSF  singleflight.Group
	mu      sync.Mutex
	closed  bool
	clients map[string]config_client.IConfigClient
}

var _ ConfigClient = (*NacosConfigClient)(nil)

// NewNacosConfigClient 构造生产级 Nacos Config 中心客户端（支持多节点 serverAddr 逗号分隔）。
func NewNacosConfigClient(cfg config.NacosConfig) (*NacosConfigClient, error) {
	servers, err := parseNacosServerConfigs(cfg.ServerAddr)
	if err != nil {
		return nil, err
	}
	return &NacosConfigClient{
		cfg:           cfg,
		serverConfigs: servers,
		clients:       make(map[string]config_client.IConfigClient),
	}, nil
}

func (c *NacosConfigClient) clientForNamespace(namespace string) (config_client.IConfigClient, error) {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = strings.TrimSpace(c.cfg.Namespace)
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, fmt.Errorf("registry: nacos config client is closed")
	}
	if cli, ok := c.clients[ns]; ok {
		c.mu.Unlock()
		return cli, nil
	}
	c.mu.Unlock()

	// 锁外通过 singleflight 初始化底层 gRPC 连接，避免慢建连阻塞其他 namespace 或 Close()。
	val, err, _ := c.initSF.Do(ns, func() (any, error) {
		opts := []constant.ClientOption{
			constant.WithNamespaceId(ns),
			constant.WithTimeoutMs(5000),
			constant.WithNotLoadCacheAtStart(true),
			constant.WithLogLevel("warn"),
		}
		if c.cfg.Username != "" {
			opts = append(opts, constant.WithUsername(c.cfg.Username), constant.WithPassword(c.cfg.Password))
		}
		if c.cfg.AccessKey != "" {
			opts = append(opts, constant.WithAccessKey(c.cfg.AccessKey), constant.WithSecretKey(c.cfg.SecretKey))
		}
		if cacheDir := strings.TrimSpace(c.cfg.CacheDir); cacheDir != "" {
			opts = append(opts,
				constant.WithCacheDir(filepath.Join(cacheDir, "sdk-cache")),
				constant.WithLogDir(filepath.Join(cacheDir, "sdk-log")),
			)
		}

		clientCfg := *constant.NewClientConfig(opts...)
		cli, err := clients.NewConfigClient(vo.NacosClientParam{
			ClientConfig:  &clientCfg,
			ServerConfigs: c.serverConfigs,
		})
		if err != nil {
			return nil, fmt.Errorf("registry: create nacos config client (namespace=%q): %w", ns, err)
		}

		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			cli.CloseClient()
			return nil, fmt.Errorf("registry: nacos config client is closed")
		}
		if existing, ok := c.clients[ns]; ok {
			cli.CloseClient()
			return existing, nil
		}
		c.clients[ns] = cli
		return cli, nil
	})
	if err != nil {
		return nil, err
	}
	return val.(config_client.IConfigClient), nil
}

func (c *NacosConfigClient) withClient(
	ctx context.Context,
	namespace, group, dataID string,
	fn func(config_client.IConfigClient, vo.ConfigParam) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cli, err := c.clientForNamespace(namespace)
	if err != nil {
		return err
	}
	return fn(cli, vo.ConfigParam{
		DataId: strings.TrimSpace(dataID),
		Group:  strings.TrimSpace(group),
	})
}

// GetConfig 从 Nacos Config 拉取指定 (namespace, group, dataID) 配置正文。
func (c *NacosConfigClient) GetConfig(ctx context.Context, namespace, group, dataID string) (string, error) {
	var content string
	err := c.withClient(ctx, namespace, group, dataID, func(cli config_client.IConfigClient, p vo.ConfigParam) error {
		var getErr error
		content, getErr = cli.GetConfig(p)
		if getErr != nil {
			return fmt.Errorf("registry: nacos get config (%s/%s/%s): %w", namespace, group, dataID, getErr)
		}
		return nil
	})
	return content, err
}

// ListenConfig 注册 Nacos Config 变更监听。
func (c *NacosConfigClient) ListenConfig(ctx context.Context, namespace, group, dataID string, onChange func(content string)) error {
	return c.withClient(ctx, namespace, group, dataID, func(cli config_client.IConfigClient, p vo.ConfigParam) error {
		p.OnChange = func(_, _, _, data string) {
			if onChange != nil {
				onChange(data)
			}
		}
		return cli.ListenConfig(p)
	})
}

// CancelListenConfig 取消 Nacos Config 变更监听。
func (c *NacosConfigClient) CancelListenConfig(ctx context.Context, namespace, group, dataID string) error {
	return c.withClient(ctx, namespace, group, dataID, func(cli config_client.IConfigClient, p vo.ConfigParam) error {
		return cli.CancelListenConfig(p)
	})
}

// Close 关闭全部按 namespace 缓存的底层 gRPC 客户端连接。
func (c *NacosConfigClient) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	clientsCopy := make([]config_client.IConfigClient, 0, len(c.clients))
	for _, cli := range c.clients {
		clientsCopy = append(clientsCopy, cli)
	}
	clear(c.clients)
	c.mu.Unlock()

	for _, cli := range clientsCopy {
		cli.CloseClient()
	}
}

func parseNacosServerConfigs(serverAddr string) ([]constant.ServerConfig, error) {
	return parseNacosEndpointConfigs(serverAddr, true)
}

func parseNacosEndpointConfigs(serverAddr string, requireGRPCOffset bool) ([]constant.ServerConfig, error) {
	var out []constant.ServerConfig
	for _, item := range strings.Split(strings.TrimSpace(serverAddr), ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		scheme, contextPath, hostport := "http", "/nacos", item
		if strings.Contains(item, "://") {
			u, err := url.Parse(item)
			if err != nil || u.Host == "" {
				return nil, fmt.Errorf("%w: invalid nacos serverAddr %q", ErrInvalidArgument, item)
			}
			if u.Scheme != "http" && u.Scheme != "https" {
				return nil, fmt.Errorf("%w: unsupported nacos scheme %q", ErrInvalidArgument, u.Scheme)
			}
			scheme, hostport = u.Scheme, u.Host
			if p := strings.TrimRight(u.Path, "/"); p != "" {
				contextPath = p
			}
		}

		host, port := "", uint64(defaultNacosHTTPPort)
		if h, pStr, splitErr := net.SplitHostPort(hostport); splitErr == nil {
			parsedPort, err := strconv.ParseUint(pStr, 10, 16)
			if err != nil || parsedPort == 0 {
				return nil, fmt.Errorf("%w: invalid nacos port in %q", ErrInvalidArgument, item)
			}
			host, port = h, parsedPort
		} else {
			// 无端口 IPv6 字面量（如 "[::1]" 或 "::1"）允许剥离方括号后使用默认 8848 端口。
			host = strings.TrimSuffix(strings.TrimPrefix(hostport, "["), "]")
			if strings.Contains(host, ":") && net.ParseIP(host) == nil {
				return nil, fmt.Errorf("%w: invalid nacos host:port %q", ErrInvalidArgument, item)
			}
		}
		if strings.TrimSpace(host) == "" {
			return nil, fmt.Errorf("%w: empty nacos host in %q", ErrInvalidArgument, item)
		}
		opts := []constant.ServerOption{
			constant.WithScheme(scheme),
			constant.WithContextPath(contextPath),
		}
		if requireGRPCOffset {
			if port+nacosGRPCOffset > 65535 {
				return nil, fmt.Errorf("%w: nacos grpc port (%d) exceeds 65535 for %q", ErrInvalidArgument, port+nacosGRPCOffset, item)
			}
			opts = append(opts, constant.WithGrpcPort(port+nacosGRPCOffset))
		}

		out = append(out, *constant.NewServerConfig(host, port, opts...))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: nacos.serverAddr is required", ErrInvalidArgument)
	}
	return out, nil
}
