package auth

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/internal/config"
)

// IPResolver 抽象 DNS 主机解析能力（标准库 *net.Resolver 默认实现，测试可注入 fake）。
type IPResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type rawDialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// ProtectedClientOption 配置受保护出站 HTTP 客户端的可选参数。
type ProtectedClientOption func(*protectedClientOptions)

type protectedClientOptions struct {
	resolver IPResolver
	rawDial  rawDialFunc
}

// WithResolver 覆盖出站 SSRF 拨号器使用的 DNS 解析器（用于确定性测试或自定义 DNS 解析）。
func WithResolver(r IPResolver) ProtectedClientOption {
	return func(o *protectedClientOptions) {
		o.resolver = r
	}
}

// withRawDialContext 仅用于包内单测，在完成全部 SSRF 校验后拦截已验证的 IP:port 连接。
func withRawDialContext(fn rawDialFunc) ProtectedClientOption {
	return func(o *protectedClientOptions) {
		o.rawDial = fn
	}
}

// nonRetryableEndpointError 包装 ErrInvalidEndpointURL 并声明不可重试，
// 使上层 HTTP 重试传输层（如 streamutil）在 SSRF 确定性拦截时立即中止而非白等退避重试。
type nonRetryableEndpointError struct {
	reason string
}

func (e nonRetryableEndpointError) Error() string {
	return fmt.Sprintf("%s: %s", ErrInvalidEndpointURL.Error(), e.reason)
}

func (e nonRetryableEndpointError) Unwrap() error {
	return ErrInvalidEndpointURL
}

func (e nonRetryableEndpointError) Retryable() bool {
	return false
}

func invalidEndpointErr(format string, args ...any) error {
	return nonRetryableEndpointError{reason: fmt.Sprintf(format, args...)}
}

var (
	// 无论是否信任内网，均硬禁云元数据网段，防止容器/云服务器凭证泄露。
	cloudMetadataPrefixes = mustParsePrefixes(
		"100.100.100.200/32", // 阿里云云元数据地址
		"169.254.0.0/16",     // AWS/GCP/Azure 等链路本地与云元数据
		"fd00:ec2::254/128",  // AWS IPv6 云元数据地址
	)

	// 默认禁止的非公网/特殊用途网段：未配置 allowedCidrs 时全部拦截，显式配置在 allowedCidrs 且未命中 blockedCidrs 时放行。
	defaultBlockedPrefixes = mustParsePrefixes(
		"0.0.0.0/8",
		"10.0.0.0/8",
		"100.64.0.0/10",
		"100.100.100.200/32", // 阿里云云元数据地址
		"127.0.0.0/8",
		"169.254.0.0/16", // 链路本地与云元数据（AWS/GCP/Azure 等）
		"172.16.0.0/12",
		"192.0.0.0/24",
		"192.0.2.0/24",
		"192.168.0.0/16",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"::/96", // 未指定 ::/128、回环 ::1/128 及已废弃 IPv4-compatible IPv6（如 ::127.0.0.1）
		"::ffff:0:0:0/96",
		"64:ff9b::/96",
		"64:ff9b:1::/48",
		"100::/64",
		"2001::/32",
		"2001:db8::/32",
		"2002::/16",
		"fc00::/7",
		"fd00:ec2::254/128", // AWS IPv6 云元数据地址
		"fe80::/10",
		"fec0::/10",
		"ff00::/8",
	)
)

func mustParsePrefixes(raws ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(raws))
	for _, raw := range raws {
		p, err := netip.ParsePrefix(raw)
		if err != nil {
			panic("auth: invalid built-in CIDR " + raw + ": " + err.Error())
		}
		out = append(out, p.Masked())
	}
	return out
}

// EndpointValidator 对上游 LLM base_url 与业务 MCP url 执行出站 SSRF 校验。
type EndpointValidator struct {
	exactDomains        map[string]struct{}
	wildcardDomains     []string // 保存去掉 "*" 后的 ".example.com" 后缀，仅匹配单级子域
	allowedCIDRs        []netip.Prefix
	blockedCIDRs        []netip.Prefix
	trustPrivateNetwork bool
}

// WithTrustedPrivateNetwork 返回一个副本校验器，专用于 Nacos MCP Registry 动态发现的端点：
// 免配 allowedDomains/allowedCidrs 白名单并放行私有内网地址，但继续强制拦截云元数据与 blockedCIDRs（含中台自身基础设施 IP）。
func (v *EndpointValidator) WithTrustedPrivateNetwork() *EndpointValidator {
	if v == nil {
		return &EndpointValidator{trustPrivateNetwork: true}
	}
	cp := *v
	cp.trustPrivateNetwork = true
	return &cp
}

// NewEndpointValidator 根据 SSRF 白名单/黑名单配置构造端点校验器。
func NewEndpointValidator(cfg config.SSRFConfig) (*EndpointValidator, error) {
	v := &EndpointValidator{
		exactDomains: make(map[string]struct{}, len(cfg.AllowedDomains)),
	}
	for i, raw := range cfg.AllowedDomains {
		if !config.ValidDomainRule(raw) {
			return nil, fmt.Errorf("auth: invalid ssrf.allowedDomains[%d]", i)
		}
		lower := strings.ToLower(raw)
		if strings.HasPrefix(lower, "*.") {
			v.wildcardDomains = append(v.wildcardDomains, lower[1:]) // ".example.com"
		} else {
			v.exactDomains[lower] = struct{}{}
		}
	}
	var err error
	if v.allowedCIDRs, err = parsePrefixes("allowedCidrs", cfg.AllowedCIDRs); err != nil {
		return nil, err
	}
	if v.blockedCIDRs, err = parsePrefixes("blockedCidrs", cfg.BlockedCIDRs); err != nil {
		return nil, err
	}
	return v, nil
}

func parsePrefixes(field string, raws []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(raws))
	for i, raw := range raws {
		p, err := netip.ParsePrefix(raw)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid ssrf.%s[%d]: %w", field, i, err)
		}
		// 拒绝掩码长度 < 96 的 IPv4-mapped IPv6 前缀（如误写 ::ffff:10.0.0.0/16 漏加 96 偏移），
		// 防止被意外放宽为 0.0.0.0/0；合法的 >= 96 前缀统一解包为 IPv4 前缀以对齐 Unmap 口径。
		addr := p.Addr()
		if addr.Is4In6() {
			if p.Bits() < 96 {
				return nil, fmt.Errorf("auth: invalid ssrf.%s[%d]: IPv4-mapped IPv6 prefix must be >= /96", field, i)
			}
			p = netip.PrefixFrom(addr.Unmap(), p.Bits()-96)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func (v *EndpointValidator) hasAllowlist() bool {
	return len(v.exactDomains) > 0 || len(v.wildcardDomains) > 0 || len(v.allowedCIDRs) > 0
}

func normalizeDomainHost(host string) (string, bool) {
	host = strings.ToLower(host)
	host = strings.TrimSuffix(host, ".")
	if !config.ValidHostname(host) {
		return "", false
	}
	return host, true
}

func (v *EndpointValidator) matchDomain(host string) bool {
	norm, ok := normalizeDomainHost(host)
	if !ok {
		return false
	}
	if _, exact := v.exactDomains[norm]; exact {
		return true
	}
	for _, suffix := range v.wildcardDomains {
		if strings.HasSuffix(norm, suffix) {
			prefix := strings.TrimSuffix(norm, suffix)
			// 仅匹配单级子域：prefix 必须非空且不含 "."。
			if prefix != "" && !strings.Contains(prefix, ".") {
				return true
			}
		}
	}
	return false
}

func matchesAnyPrefix(prefixes []netip.Prefix, addr netip.Addr) bool {
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func (v *EndpointValidator) validateAddr(addr netip.Addr, domainAllowed bool) error {
	if !addr.IsValid() || addr.Zone() != "" {
		return invalidEndpointErr("invalid target IP")
	}
	addr = addr.Unmap()
	if matchesAnyPrefix(v.blockedCIDRs, addr) {
		return invalidEndpointErr("target IP is in blocked CIDR")
	}
	if v.trustPrivateNetwork {
		if matchesAnyPrefix(cloudMetadataPrefixes, addr) {
			return invalidEndpointErr("target IP is cloud metadata")
		}
		return nil
	}
	if matchesAnyPrefix(defaultBlockedPrefixes, addr) {
		if !matchesAnyPrefix(v.allowedCIDRs, addr) {
			return invalidEndpointErr("target IP requires explicit allowedCidrs")
		}
		return nil
	}
	if domainAllowed || matchesAnyPrefix(v.allowedCIDRs, addr) {
		return nil
	}
	return invalidEndpointErr("target IP is not in allowlist")
}

func parseValidPort(port string) (int, bool) {
	if port == "" {
		return 0, false
	}
	for _, ch := range port {
		if ch < '0' || ch > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return 0, false
	}
	return n, true
}

// ValidateURL 校验单个出站 URL 格式与目标网段/域名白名单是否合法（纯静态校验，不触发 DNS）。
func (v *EndpointValidator) ValidateURL(raw string) error {
	if v == nil || (!v.trustPrivateNetwork && !v.hasAllowlist()) {
		return invalidEndpointErr("outbound allowlist is empty")
	}
	if raw == "" || !utf8.ValidString(raw) || raw != strings.TrimSpace(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return invalidEndpointErr("malformed url")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Host == "" {
		return invalidEndpointErr("malformed url")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return invalidEndpointErr("unsupported scheme %q", u.Scheme)
	}

	host, err := parseURLHost(u.Host)
	if err != nil {
		return err
	}
	if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
		return v.validateAddr(addr, false)
	}
	if v.trustPrivateNetwork {
		if _, ok := normalizeDomainHost(host); !ok {
			return invalidEndpointErr("invalid host")
		}
		return nil
	}
	if !v.matchDomain(host) {
		return invalidEndpointErr("host is not in allowedDomains")
	}
	return nil
}

func parseURLHost(hostport string) (string, error) {
	if strings.HasPrefix(hostport, "[") {
		if strings.HasSuffix(hostport, "]") {
			host := hostport[1 : len(hostport)-1]
			if addr, err := netip.ParseAddr(host); err != nil || !addr.Is6() {
				return "", invalidEndpointErr("invalid IPv6 host")
			}
			return host, nil
		}
		host, port, err := net.SplitHostPort(hostport)
		if err != nil {
			return "", invalidEndpointErr("invalid IPv6 hostport")
		}
		if _, ok := parseValidPort(port); !ok {
			return "", invalidEndpointErr("invalid port")
		}
		if addr, err := netip.ParseAddr(host); err != nil || !addr.Is6() {
			return "", invalidEndpointErr("invalid IPv6 host")
		}
		return host, nil
	}
	if strings.Contains(hostport, ":") {
		host, port, err := net.SplitHostPort(hostport)
		if err != nil || host == "" {
			return "", invalidEndpointErr("invalid hostport")
		}
		if _, ok := parseValidPort(port); !ok {
			return "", invalidEndpointErr("invalid port")
		}
		return host, nil
	}
	if hostport == "" {
		return "", invalidEndpointErr("empty host")
	}
	return hostport, nil
}

func (v *EndpointValidator) dialContext(resolver IPResolver, rawDial rawDialFunc) rawDialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if v == nil || (!v.trustPrivateNetwork && !v.hasAllowlist()) {
			return nil, invalidEndpointErr("outbound allowlist is empty")
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, invalidEndpointErr("invalid dial address")
		}
		if _, ok := parseValidPort(port); !ok {
			return nil, invalidEndpointErr("invalid dial port")
		}

		if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
			if err := v.validateAddr(addr, false); err != nil {
				return nil, err
			}
			return rawDial(ctx, network, net.JoinHostPort(addr.Unmap().String(), port))
		}

		if v.trustPrivateNetwork {
			if _, ok := normalizeDomainHost(host); !ok {
				return nil, invalidEndpointErr("invalid host")
			}
		} else if !v.matchDomain(host) {
			return nil, invalidEndpointErr("host is not in allowedDomains")
		}
		ipAddrs, err := resolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("auth: resolve outbound host: %w", err)
		}
		if len(ipAddrs) == 0 {
			return nil, invalidEndpointErr("host resolved to no IP addresses")
		}

		// 强制对 DNS 返回的全部 IP 做全量校验，任一非法即整次拒绝（防多记录混入内网/回环 IP）。
		validated := make([]netip.Addr, 0, len(ipAddrs))
		for _, ipAddr := range ipAddrs {
			if ipAddr.Zone != "" {
				return nil, invalidEndpointErr("zoned IP address is not allowed")
			}
			addr, ok := netip.AddrFromSlice(ipAddr.IP)
			if !ok {
				return nil, invalidEndpointErr("invalid resolved IP")
			}
			if err := v.validateAddr(addr, true); err != nil {
				return nil, err
			}
			validated = append(validated, addr.Unmap())
		}

		// 直接连接已校验的 IP 字面量，消除二次 DNS 解析引起的 TOCTOU DNS Rebinding。
		var lastErr error
		for _, addr := range validated {
			conn, dialErr := rawDial(ctx, network, net.JoinHostPort(addr.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return nil, lastErr
	}
}

type protectedTransport struct {
	validator *EndpointValidator
	base      *http.Transport
}

func (t *protectedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, invalidEndpointErr("empty request url")
	}
	if err := t.validator.ValidateURL(req.URL.String()); err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	// 在 Transport 层同步兜底拦截所有 3xx 重定向，防止调用方绕过 CheckRedirect 造成 SSRF。
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, invalidEndpointErr("redirects are not allowed (HTTP %d)", resp.StatusCode)
	}
	return resp, nil
}

// NewProtectedHTTPClient 返回带拨号期二次 IP 校验、禁代理与 3xx 重定向拦截的出站 HTTP 客户端。
// timeout == 0 时不设整请求超时（保留拨号、TLS 握手与响应头超时），适配大模型或 MCP 长 SSE 流式响应。
func NewProtectedHTTPClient(cfg config.SSRFConfig, timeout time.Duration, opts ...ProtectedClientOption) (*http.Client, error) {
	validator, err := NewEndpointValidator(cfg)
	if err != nil {
		return nil, err
	}
	return validator.NewProtectedHTTPClient(timeout, opts...), nil
}

// NewProtectedHTTPClient 基于当前校验器规则构造受保护的出站 HTTP 客户端。
func (v *EndpointValidator) NewProtectedHTTPClient(timeout time.Duration, opts ...ProtectedClientOption) *http.Client {
	o := protectedClientOptions{
		resolver: net.DefaultResolver,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.resolver == nil {
		o.resolver = net.DefaultResolver
	}
	if o.rawDial == nil {
		dialer := &net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		o.rawDial = dialer.DialContext
	}

	baseTransport := &http.Transport{
		Proxy:                 nil, // 显式禁用 HTTP_PROXY / HTTPS_PROXY，防止经代理绕过 IP 校验
		DialContext:           v.dialContext(o.resolver, o.rawDial),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 120 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &http.Client{
		Timeout: timeout,
		Transport: &protectedTransport{
			validator: v,
			base:      baseTransport,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return invalidEndpointErr("redirects are not allowed")
		},
	}
}
