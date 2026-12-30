package config

import (
	"fmt"
	"net/url"
	"strings"
)

// NacosBootstrapConfig 描述通过 MAGENT_NACOS_DSN 启动拉取平台 server.yaml 所需的连接与定位参数。
type NacosBootstrapConfig struct {
	Nacos  NacosConfig
	Group  string
	DataID string
}

// ParseNacosDSN 解析 Nacos 启动配置 DSN。
// 支持格式：
//
//	host:8848?namespace=<ns>&username=<user>&password=<pass>&group=<group>&dataId=<dataId>
//	http(s)://host:8848/nacos?namespace=<ns>&accessKey=<ak>&secretKey=<sk>&group=<group>&dataId=<dataId>
//
// 支持多节点逗号分隔（如 "nacos-1:8848,nacos-2:8848?..."）。
// 错误信息绝不回显原始 DSN 或凭据，避免日志泄露密码。
func ParseNacosDSN(dsn string) (NacosBootstrapConfig, error) {
	raw := strings.TrimSpace(dsn)
	if raw == "" {
		return NacosBootstrapConfig{}, fmt.Errorf("config: empty nacos bootstrap DSN")
	}

	addrPart, queryPart, hasQuery := strings.Cut(raw, "?")
	serverAddr := strings.TrimSpace(addrPart)
	if serverAddr == "" {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN missing server address")
	}
	if !hasQuery || strings.TrimSpace(queryPart) == "" {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN missing query parameters (group and dataId required)")
	}

	params, err := url.ParseQuery(queryPart)
	if err != nil {
		return NacosBootstrapConfig{}, fmt.Errorf("config: invalid nacos bootstrap DSN query parameters")
	}

	group := strings.TrimSpace(params.Get("group"))
	dataID := strings.TrimSpace(params.Get("dataId"))
	if group == "" {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN missing group")
	}
	if dataID == "" {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN missing dataId")
	}

	// Nacos 2.x/3.x gRPC API 中 public 命名空间的 namespaceId 为空字符串。
	namespace := strings.TrimSpace(params.Get("namespace"))
	if strings.EqualFold(namespace, "public") {
		namespace = ""
	}

	nacosCfg := NacosConfig{
		ServerAddr: serverAddr,
		Namespace:  namespace,
		Username:   strings.TrimSpace(params.Get("username")),
		Password:   params.Get("password"),
		AccessKey:  strings.TrimSpace(params.Get("accessKey")),
		SecretKey:  params.Get("secretKey"),
		CacheDir:   strings.TrimSpace(params.Get("cacheDir")),
	}
	if !paired(nacosCfg.Username, nacosCfg.Password) {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN username and password must be set together")
	}
	if !paired(nacosCfg.AccessKey, nacosCfg.SecretKey) {
		return NacosBootstrapConfig{}, fmt.Errorf("config: nacos bootstrap DSN accessKey and secretKey must be set together")
	}

	return NacosBootstrapConfig{
		Nacos:  nacosCfg,
		Group:  group,
		DataID: dataID,
	}, nil
}
