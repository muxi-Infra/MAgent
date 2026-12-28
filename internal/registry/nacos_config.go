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
	defer c.mu.Unlock()
	if c.closed {
		return nil, fmt.Errorf("registry: nacos config client is closed")
	}
	if cli, ok := c.clients[ns]; ok {
		return cli, nil
	}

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
	c.clients[ns] = cli
	return cli, nil
}

// GetConfig 从 Nacos Config 拉取指定 (namespace, group, dataID) 配置正文。
func (c *NacosConfigClient) GetConfig(ctx context.Context, namespace, group, dataID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	cli, err := c.clientForNamespace(namespace)
	if err != nil {
		return "", err
	}
	content, err := cli.GetConfig(vo.ConfigParam{
		DataId: strings.TrimSpace(dataID),
		Group:  strings.TrimSpace(group),
	})
	if err != nil {
		return "", fmt.Errorf("registry: nacos get config (%s/%s/%s): %w", namespace, group, dataID, err)
	}
	return content, nil
}

// ListenConfig 注册 Nacos Config 变更监听。
func (c *NacosConfigClient) ListenConfig(ctx context.Context, namespace, group, dataID string, onChange func(content string)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cli, err := c.clientForNamespace(namespace)
	if err != nil {
		return err
	}
	return cli.ListenConfig(vo.ConfigParam{
		DataId: strings.TrimSpace(dataID),
		Group:  strings.TrimSpace(group),
		OnChange: func(_, _, _, data string) {
			if onChange != nil {
				onChange(data)
			}
		},
	})
}

// CancelListenConfig 取消 Nacos Config 变更监听。
func (c *NacosConfigClient) CancelListenConfig(ctx context.Context, namespace, group, dataID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cli, err := c.clientForNamespace(namespace)
	if err != nil {
		return err
	}
	return cli.CancelListenConfig(vo.ConfigParam{
		DataId: strings.TrimSpace(dataID),
		Group:  strings.TrimSpace(group),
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
	rawList := strings.Split(strings.TrimSpace(serverAddr), ",")
	var out []constant.ServerConfig
	for _, item := range rawList {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		scheme := "http"
		contextPath := "/nacos"
		hostport := item
		if strings.Contains(item, "://") {
			u, err := url.Parse(item)
			if err != nil || u.Host == "" {
				return nil, fmt.Errorf("%w: invalid nacos serverAddr %q", ErrInvalidArgument, item)
			}
			if u.Scheme != "http" && u.Scheme != "https" {
				return nil, fmt.Errorf("%w: unsupported nacos scheme %q", ErrInvalidArgument, u.Scheme)
			}
			scheme = u.Scheme
			hostport = u.Host
			if p := strings.TrimRight(u.Path, "/"); p != "" {
				contextPath = p
			}
		}

		host := hostport
		port := uint64(defaultNacosHTTPPort)
		if strings.Contains(hostport, ":") {
			h, pStr, err := net.SplitHostPort(hostport)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid nacos host:port %q", ErrInvalidArgument, item)
			}
			parsedPort, err := strconv.ParseUint(pStr, 10, 16)
			if err != nil || parsedPort == 0 {
				return nil, fmt.Errorf("%w: invalid nacos port in %q", ErrInvalidArgument, item)
			}
			host = h
			port = parsedPort
		}
		if strings.TrimSpace(host) == "" {
			return nil, fmt.Errorf("%w: empty nacos host in %q", ErrInvalidArgument, item)
		}

		sc := *constant.NewServerConfig(
			host,
			port,
			constant.WithScheme(scheme),
			constant.WithContextPath(contextPath),
			constant.WithGrpcPort(port+nacosGRPCOffset),
		)
		out = append(out, sc)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: nacos.serverAddr is required", ErrInvalidArgument)
	}
	return out, nil
}
