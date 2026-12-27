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

var (
	// 永远硬禁网段：即使配置在 allowedCidrs 中也不可放行，覆盖回环、未指定、链路本地、云元数据、组播与保留/过渡段。
	hardBlockedPrefixes = mustParsePrefixes(
		"0.0.0.0/8",
		"100.100.100.200/32", // 阿里云云元数据地址
		"127.0.0.0/8",
		"169.254.0.0/16", // 链路本地与云元数据（AWS/GCP/Azure 等）
		"192.0.0.0/24",
		"192.0.2.0/24",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"::/128",
		"::1/128",
		"64:ff9b::/96",
		"64:ff9b:1::/48",
		"100::/64",
		"2001::/32",
		"2001:db8::/32",
		"2002::/16",
		"fd00:ec2::254/128", // AWS IPv6 云元数据地址
		"fe80::/10",
		"fec0::/10",
		"ff00::/8",
	)

	// 私有内网段：默认禁止，仅在显式命中 allowedCidrs 且未命中 blockedCidrs 时放行。
	privatePrefixes = mustParsePrefixes(
		"10.0.0.0/8",
		"100.64.0.0/10",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"fc00::/7",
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
	exactDomains    map[string]struct{}
	wildcardDomains []string // 保存去掉 "*" 后的 ".example.com" 后缀，仅匹配单级子域
	allowedCIDRs    []netip.Prefix
	blockedCIDRs    []netip.Prefix
}

// NewEndpointValidator 根据 SSRF 白名单/黑名单配置构造端点校验器。
func NewEndpointValidator(cfg config.SSRFConfig) (*EndpointValidator, error) {
	v := &EndpointValidator{
		exactDomains: make(map[string]struct{}, len(cfg.AllowedDomains)),
	}
	for i, raw := range cfg.AllowedDomains {
		if !validDomainRule(raw) {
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
		// 统一去掉 IPv4-mapped IPv6 包装，保证前缀匹配口径与 Unmap 后的地址一致。
		addr := p.Addr()
		if addr.Is4In6() {
			bits := p.Bits() - 96
			if bits < 0 {
				bits = 0
			}
			p = netip.PrefixFrom(addr.Unmap(), bits)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func validDomainRule(domain string) bool {
	if len(domain) > 253 || domain == "" {
		return false
	}
	host := domain
	if strings.HasPrefix(host, "*.") {
		host = strings.TrimPrefix(host, "*.")
		if host == "" || !strings.Contains(host, ".") {
			return false
		}
	}
	return validHostname(host)
}

func validHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			isLetter := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
			if !isLetter && (ch < '0' || ch > '9') && ch != '-' {
				return false
			}
		}
	}
	return true
}

func (v *EndpointValidator) hasAllowlist() bool {
	return len(v.exactDomains) > 0 || len(v.wildcardDomains) > 0 || len(v.allowedCIDRs) > 0
}

func normalizeDomainHost(host string) (string, bool) {
	host = strings.ToLower(host)
	host = strings.TrimSuffix(host, ".")
	if !validHostname(host) {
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
		return fmt.Errorf("%w: invalid target IP", ErrInvalidEndpointURL)
	}
	addr = addr.Unmap()
	if matchesAnyPrefix(hardBlockedPrefixes, addr) {
		return fmt.Errorf("%w: target IP is permanently blocked", ErrInvalidEndpointURL)
	}
	if matchesAnyPrefix(v.blockedCIDRs, addr) {
		return fmt.Errorf("%w: target IP is in blocked CIDR", ErrInvalidEndpointURL)
	}
	if matchesAnyPrefix(privatePrefixes, addr) {
		if !matchesAnyPrefix(v.allowedCIDRs, addr) {
			return fmt.Errorf("%w: private target IP requires explicit allowedCidrs", ErrInvalidEndpointURL)
		}
		return nil
	}
	if domainAllowed || matchesAnyPrefix(v.allowedCIDRs, addr) {
		return nil
	}
	return fmt.Errorf("%w: target IP is not in allowlist", ErrInvalidEndpointURL)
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
	if v == nil || !v.hasAllowlist() {
		return fmt.Errorf("%w: outbound allowlist is empty", ErrInvalidEndpointURL)
	}
	if raw == "" || !utf8.ValidString(raw) || raw != strings.TrimSpace(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return fmt.Errorf("%w: malformed url", ErrInvalidEndpointURL)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Host == "" {
		return fmt.Errorf("%w: malformed url", ErrInvalidEndpointURL)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: unsupported scheme %q", ErrInvalidEndpointURL, u.Scheme)
	}

	host, err := parseURLHost(u.Host)
	if err != nil {
		return err
	}
	if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
		return v.validateAddr(addr, false)
	}
	if !v.matchDomain(host) {
		return fmt.Errorf("%w: host is not in allowedDomains", ErrInvalidEndpointURL)
	}
	return nil
}

func parseURLHost(hostport string) (string, error) {
	if strings.HasPrefix(hostport, "[") {
		if strings.HasSuffix(hostport, "]") {
			host := hostport[1 : len(hostport)-1]
			if _, err := netip.ParseAddr(host); err != nil {
				return "", fmt.Errorf("%w: invalid IPv6 host", ErrInvalidEndpointURL)
			}
			return host, nil
		}
		host, port, err := net.SplitHostPort(hostport)
		if err != nil {
			return "", fmt.Errorf("%w: invalid IPv6 hostport", ErrInvalidEndpointURL)
		}
		if _, ok := parseValidPort(port); !ok {
			return "", fmt.Errorf("%w: invalid port", ErrInvalidEndpointURL)
		}
		if _, err := netip.ParseAddr(host); err != nil {
			return "", fmt.Errorf("%w: invalid IPv6 host", ErrInvalidEndpointURL)
		}
		return host, nil
	}
	if strings.Contains(hostport, ":") {
		host, port, err := net.SplitHostPort(hostport)
		if err != nil || host == "" {
			return "", fmt.Errorf("%w: invalid hostport", ErrInvalidEndpointURL)
		}
		if _, ok := parseValidPort(port); !ok {
			return "", fmt.Errorf("%w: invalid port", ErrInvalidEndpointURL)
		}
		return host, nil
	}
	if hostport == "" {
		return "", fmt.Errorf("%w: empty host", ErrInvalidEndpointURL)
	}
	return hostport, nil
}

func (v *EndpointValidator) dialContext(resolver IPResolver, rawDial rawDialFunc) rawDialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if v == nil || !v.hasAllowlist() {
			return nil, fmt.Errorf("%w: outbound allowlist is empty", ErrInvalidEndpointURL)
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid dial address", ErrInvalidEndpointURL)
		}
		if _, ok := parseValidPort(port); !ok {
			return nil, fmt.Errorf("%w: invalid dial port", ErrInvalidEndpointURL)
		}

		if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
			if err := v.validateAddr(addr, false); err != nil {
				return nil, err
			}
			return rawDial(ctx, network, net.JoinHostPort(addr.Unmap().String(), port))
		}

		if !v.matchDomain(host) {
			return nil, fmt.Errorf("%w: host is not in allowedDomains", ErrInvalidEndpointURL)
		}
		ipAddrs, err := resolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("auth: resolve outbound host: %w", err)
		}
		if len(ipAddrs) == 0 {
			return nil, fmt.Errorf("%w: host resolved to no IP addresses", ErrInvalidEndpointURL)
		}

		// 强制对 DNS 返回的全部 IP 做全量校验，任一非法即整次拒绝（防多记录混入内网/回环 IP）。
		validated := make([]netip.Addr, 0, len(ipAddrs))
		for _, ipAddr := range ipAddrs {
			if ipAddr.Zone != "" {
				return nil, fmt.Errorf("%w: zoned IP address is not allowed", ErrInvalidEndpointURL)
			}
			addr, ok := netip.AddrFromSlice(ipAddr.IP)
			if !ok {
				return nil, fmt.Errorf("%w: invalid resolved IP", ErrInvalidEndpointURL)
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
		return nil, fmt.Errorf("%w: empty request url", ErrInvalidEndpointURL)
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
		return nil, fmt.Errorf("%w: redirects are not allowed (HTTP %d)", ErrInvalidEndpointURL, resp.StatusCode)
	}
	return resp, nil
}

// NewProtectedHTTPClient 返回带拨号期二次 IP 校验、禁代理与 3xx 重定向拦截的出站 HTTP 客户端。
// timeout == 0 时不设整请求超时（仅保留连接与 TLS 握手超时），适配大模型长 SSE 流式响应。
func NewProtectedHTTPClient(cfg config.SSRFConfig, timeout time.Duration, opts ...ProtectedClientOption) (*http.Client, error) {
	validator, err := NewEndpointValidator(cfg)
	if err != nil {
		return nil, err
	}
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
		DialContext:           validator.dialContext(o.resolver, o.rawDial),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &http.Client{
		Timeout: timeout,
		Transport: &protectedTransport{
			validator: validator,
			base:      baseTransport,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return fmt.Errorf("%w: redirects are not allowed", ErrInvalidEndpointURL)
		},
	}, nil
}
