package auth

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
)

type fakeResolver struct {
	lookup func(ctx context.Context, host string) ([]net.IPAddr, error)
}

func (f fakeResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return f.lookup(ctx, host)
}

func TestEndpointValidator_ConfigValidation(t *testing.T) {
	if _, err := NewEndpointValidator(config.SSRFConfig{AllowedDomains: []string{"*.com"}}); err == nil {
		t.Fatal("expected invalid wildcard domain to fail")
	}
	if _, err := NewEndpointValidator(config.SSRFConfig{AllowedCIDRs: []string{"not-a-cidr"}}); err == nil {
		t.Fatal("expected invalid allowed CIDR to fail")
	}
	if _, err := NewEndpointValidator(config.SSRFConfig{BlockedCIDRs: []string{"999.0.0.0/8"}}); err == nil {
		t.Fatal("expected invalid blocked CIDR to fail")
	}
	// 误把 IPv4-mapped IPv6 写成 < /96 掩码时必须 fail-closed 拒绝，禁止静默放宽为 0.0.0.0/0。
	if _, err := NewEndpointValidator(config.SSRFConfig{AllowedCIDRs: []string{"::ffff:10.20.0.0/16"}}); err == nil {
		t.Fatal("expected IPv4-mapped IPv6 prefix with mask < 96 to fail")
	}
	// 合法的 >= /96 IPv4-mapped IPv6 掩码（/112 == IPv4 /16）应正确解包匹配。
	v, err := NewEndpointValidator(config.SSRFConfig{AllowedCIDRs: []string{"::ffff:10.20.0.0/112"}})
	if err != nil {
		t.Fatalf("valid /112 IPv4-mapped CIDR rejected: %v", err)
	}
	if err := v.ValidateURL("http://10.20.1.5:8080/mcp"); err != nil {
		t.Fatalf("expected 10.20.1.5 to match ::ffff:10.20.0.0/112, got %v", err)
	}
	if err := v.ValidateURL("http://10.21.1.5:8080/mcp"); !errors.Is(err, ErrInvalidEndpointURL) {
		t.Fatalf("expected 10.21.1.5 outside /112 to be rejected, got %v", err)
	}
}

func TestEndpointValidator_ValidateURL(t *testing.T) {
	t.Run("empty allowlist fails closed", func(t *testing.T) {
		v, err := NewEndpointValidator(config.SSRFConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if err := v.ValidateURL("https://api.openai.com/v1"); !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("err=%v, want ErrInvalidEndpointURL", err)
		}
	})

	t.Run("url normalization, single-level wildcard, and scheme checks", func(t *testing.T) {
		v, err := NewEndpointValidator(config.SSRFConfig{
			AllowedDomains: []string{"api.deepseek.com", "*.openai.com"},
			AllowedCIDRs:   []string{"10.20.0.0/16", "172.16.5.0/24", "100.64.0.0/10", "fc00::/7"},
			BlockedCIDRs:   []string{"10.20.0.10/32", "100.100.100.200/32", "fd00:ec2::254/128"},
		})
		if err != nil {
			t.Fatal(err)
		}

		allowed := []string{
			"https://api.deepseek.com/v1",
			"HTTPS://API.DEEPSEEK.COM./v1/chat/completions",
			"https://api.openai.com:443/v1",
			"http://10.20.1.5:8080/mcp",
			"http://172.16.5.12:8080/mcp",
			"http://100.64.1.8:8080/mcp",
			"http://[fd12::1]:8080/mcp",
			"http://[::ffff:10.20.1.5]:8080/mcp",
		}
		for _, raw := range allowed {
			if err := v.ValidateURL(raw); err != nil {
				t.Errorf("ValidateURL(%q) = %v, want nil", raw, err)
			}
		}

		rejected := []string{
			"",
			" https://api.deepseek.com/v1",
			"https://api.deepseek.com/v1\n",
			"ftp://api.deepseek.com/v1",
			"file:///etc/passwd",
			"gopher://api.deepseek.com:70/1",
			"https://user:pass@api.deepseek.com/v1",
			"https://openai.com/v1",               // 通配符不匹配裸域
			"https://a.b.openai.com/v1",           // 通配符仅匹配单级子域
			"https://api.openai.com:99999",        // 非法端口
			"https://api.openai.com:0/v1",         // 非法端口 0
			"http://[10.20.1.5]/mcp",              // 方括号包裹 IPv4 非法（RFC 3986）
			"http://[10.20.1.5]:8080/mcp",         // 方括号包裹 IPv4+端口非法
			"http://127.0.0.1:8080/admin",         // 未授权回环地址默认禁止
			"http://[::1]:8080/admin",             // 未授权 IPv6 回环默认禁止
			"http://[::127.0.0.1]:8080/admin",     // 未授权 IPv4-compatible IPv6 默认禁止
			"http://[::ffff:0:169.254.169.254]/x", // 未授权 IPv4-translated IPv6 默认禁止
			"http://[::ffff:127.0.0.1]/x",         // 未授权 IPv4-mapped IPv6 回环默认禁止
			"http://169.254.169.254/latest",       // 未授权云元数据默认禁止
			"http://100.100.100.200/latest",       // BlockedCIDRs 优先于 AllowedCIDRs（100.64.0.0/10）
			"http://[fd00:ec2::254]/latest",       // BlockedCIDRs 优先于 AllowedCIDRs（fc00::/7）
			"http://[fe80::1]/x",                  // 未授权链路本地默认禁止
			"http://0.0.0.0:8080/",                // 未授权未指定地址默认禁止
			"http://10.20.0.10:3306/",             // BlockedCIDRs 优先于 AllowedCIDRs
			"http://10.21.0.1:8080/mcp",           // 未授权私有网段 10/8
			"http://172.17.0.1:8080/mcp",          // 未授权私有网段 172.16/12
			"http://192.168.1.1:8080/mcp",         // 未授权私有网段 192.168/16
		}
		for _, raw := range rejected {
			if err := v.ValidateURL(raw); !errors.Is(err, ErrInvalidEndpointURL) {
				t.Errorf("ValidateURL(%q) = %v, want ErrInvalidEndpointURL", raw, err)
			}
		}
	})

	t.Run("private ranges (172.16/12, CGNAT, ULA) are denied by default even when domain is allowed", func(t *testing.T) {
		v, err := NewEndpointValidator(config.SSRFConfig{
			AllowedDomains: []string{"api.openai.com"},
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, ip := range []string{"10.0.0.1", "172.16.0.1", "192.168.1.1", "100.64.0.1", "fd12::1"} {
			if err := v.ValidateURL("http://" + net.JoinHostPort(ip, "8080") + "/mcp"); !errors.Is(err, ErrInvalidEndpointURL) {
				t.Errorf("private ip %s err=%v, want ErrInvalidEndpointURL", ip, err)
			}
		}
	})
}

func TestProtectedHTTPClient_DialSecurityAndRedirects(t *testing.T) {
	// 本地测试桩仅在已通过全部 SSRF 校验后，由测试专用底层拨号钩子将目标转接到本地测试端口。
	newLocalBackend := func(handler http.HandlerFunc) *httptest.Server {
		return httptest.NewServer(handler)
	}

	t.Run("allows validated public IP and authorized private IP", func(t *testing.T) {
		backend := newLocalBackend(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok:" + r.Host))
		})
		defer backend.Close()

		var dialedAddr string
		client, err := NewProtectedHTTPClient(
			config.SSRFConfig{
				AllowedDomains: []string{"api.openai.com", "order-mcp.internal"},
				AllowedCIDRs:   []string{"10.20.0.0/16"},
			},
			5*time.Second,
			WithResolver(fakeResolver{lookup: func(_ context.Context, host string) ([]net.IPAddr, error) {
				switch host {
				case "api.openai.com":
					return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
				case "order-mcp.internal":
					return []net.IPAddr{{IP: net.ParseIP("10.20.1.9")}}, nil
				default:
					return nil, errors.New("unexpected host")
				}
			}}),
			withRawDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				dialedAddr = addr
				var d net.Dialer
				return d.DialContext(ctx, network, backend.Listener.Addr().String())
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		resp, err := client.Get("http://api.openai.com/v1/models")
		if err != nil {
			t.Fatalf("public request failed: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "ok:api.openai.com" {
			t.Fatalf("unexpected response status=%d body=%q", resp.StatusCode, string(body))
		}
		if dialedAddr != "93.184.216.34:80" {
			t.Fatalf("expected direct dial to validated IP 93.184.216.34:80, got %q", dialedAddr)
		}

		resp2, err := client.Get("http://order-mcp.internal:8080/mcp")
		if err != nil {
			t.Fatalf("authorized private request failed: %v", err)
		}
		_ = resp2.Body.Close()
		if dialedAddr != "10.20.1.9:8080" {
			t.Fatalf("expected direct dial to authorized private IP 10.20.1.9:8080, got %q", dialedAddr)
		}
	})

	t.Run("blocks unauthorized private IP, loopback, metadata, IPv4-mapped IPv6, and mixed DNS answers", func(t *testing.T) {
		cases := map[string][]net.IPAddr{
			"loopback-v4":        {{IP: net.ParseIP("127.0.0.1")}},
			"loopback-v6":        {{IP: net.ParseIP("::1")}},
			"compat-loopback":    {{IP: net.ParseIP("::127.0.0.1")}},
			"translated-meta":    {{IP: net.ParseIP("::ffff:0:169.254.169.254")}},
			"mapped-loopback":    {{IP: net.ParseIP("::ffff:127.0.0.1")}},
			"metadata-v4":        {{IP: net.ParseIP("169.254.169.254")}},
			"metadata-ali":       {{IP: net.ParseIP("100.100.100.200")}},
			"metadata-aws-v6":    {{IP: net.ParseIP("fd00:ec2::254")}},
			"link-local-v6":      {{IP: net.ParseIP("fe80::1")}},
			"unauth-private-10":  {{IP: net.ParseIP("10.99.0.1")}},
			"unauth-private-172": {{IP: net.ParseIP("172.16.1.1")}},
			"unauth-cgnat":       {{IP: net.ParseIP("100.64.1.1")}},
			"unauth-ula":         {{IP: net.ParseIP("fd12::1")}},
			"infra-blocked":      {{IP: net.ParseIP("10.20.0.10")}},
			"mixed-public-lo":    {{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("127.0.0.1")}},
			"mixed-private":      {{IP: net.ParseIP("10.20.1.5")}, {IP: net.ParseIP("10.20.0.10")}},
		}
		for name, addrs := range cases {
			t.Run(name, func(t *testing.T) {
				var dialed atomic.Bool
				client, err := NewProtectedHTTPClient(
					config.SSRFConfig{
						AllowedDomains: []string{"api.openai.com"},
						AllowedCIDRs:   []string{"10.20.0.0/16"},
						BlockedCIDRs:   []string{"10.20.0.10/32"},
					},
					2*time.Second,
					WithResolver(fakeResolver{lookup: func(context.Context, string) ([]net.IPAddr, error) {
						return addrs, nil
					}}),
					withRawDialContext(func(context.Context, string, string) (net.Conn, error) {
						dialed.Store(true)
						return nil, errors.New("should never dial blocked ip")
					}),
				)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := client.Get("http://api.openai.com/v1")
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				if !errors.Is(err, ErrInvalidEndpointURL) {
					t.Fatalf("case=%s err=%v, want ErrInvalidEndpointURL", name, err)
				}
				if dialed.Load() {
					t.Fatalf("case=%s unexpectedly dialed raw connection", name)
				}
			})
		}
	})

	t.Run("defends against DNS rebinding across requests", func(t *testing.T) {
		backend := newLocalBackend(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		defer backend.Close()

		var lookups atomic.Int32
		var dialedAddrs []string
		client, err := NewProtectedHTTPClient(
			config.SSRFConfig{AllowedDomains: []string{"rebind.example.com"}},
			2*time.Second,
			WithResolver(fakeResolver{lookup: func(context.Context, string) ([]net.IPAddr, error) {
				if lookups.Add(1) == 1 {
					return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
				}
				return []net.IPAddr{{IP: net.ParseIP("169.254.169.254")}}, nil
			}}),
			withRawDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
				dialedAddrs = append(dialedAddrs, addr)
				var d net.Dialer
				return d.DialContext(ctx, network, backend.Listener.Addr().String())
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		// 禁用连接复用以强制第二次请求重新拨号并触发 DNS 漂移。
		req1, _ := http.NewRequest(http.MethodGet, "http://rebind.example.com/1", nil)
		req1.Close = true
		resp1, err := client.Do(req1)
		if err != nil {
			t.Fatalf("first valid request failed: %v", err)
		}
		_ = resp1.Body.Close()
		if len(dialedAddrs) != 1 || dialedAddrs[0] != "93.184.216.34:80" {
			t.Fatalf("first request dialed %v, want [93.184.216.34:80]", dialedAddrs)
		}

		req2, _ := http.NewRequest(http.MethodGet, "http://rebind.example.com/2", nil)
		req2.Close = true
		resp2, err := client.Do(req2)
		if resp2 != nil && resp2.Body != nil {
			_ = resp2.Body.Close()
		}
		if !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("rebound request err=%v, want ErrInvalidEndpointURL", err)
		}
		if len(dialedAddrs) != 1 {
			t.Fatalf("rebound request must not dial: dialed=%v", dialedAddrs)
		}
	})

	t.Run("blocks all 3xx redirects at both CheckRedirect and RoundTripper layers", func(t *testing.T) {
		backend := newLocalBackend(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		})
		defer backend.Close()

		client, err := NewProtectedHTTPClient(
			config.SSRFConfig{AllowedDomains: []string{"api.openai.com"}},
			2*time.Second,
			WithResolver(fakeResolver{lookup: func(context.Context, string) ([]net.IPAddr, error) {
				return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
			}}),
			withRawDialContext(func(ctx context.Context, network, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, backend.Listener.Addr().String())
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		resp, err := client.Get("http://api.openai.com/redirect")
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("redirect via client err=%v, want ErrInvalidEndpointURL", err)
		}

		// 即使外部包裹去掉了 CheckRedirect，直接调用 Transport.RoundTrip 仍拦截 3xx。
		rawClient := &http.Client{Transport: client.Transport}
		resp2, err := rawClient.Get("http://api.openai.com/redirect")
		if resp2 != nil && resp2.Body != nil {
			_ = resp2.Body.Close()
		}
		if !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("redirect via raw transport err=%v, want ErrInvalidEndpointURL", err)
		}

		// 直接验证 client.CheckRedirect 本身生效（不依赖 protectedTransport 先行拦 3xx）。
		if client.CheckRedirect == nil {
			t.Fatal("expected non-nil CheckRedirect on protected client")
		}
		checkOnlyClient := &http.Client{CheckRedirect: client.CheckRedirect}
		resp3, err := checkOnlyClient.Get(backend.URL)
		if resp3 != nil && resp3.Body != nil {
			_ = resp3.Body.Close()
		}
		if !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("CheckRedirect direct test err=%v, want ErrInvalidEndpointURL", err)
		}
	})

	t.Run("ignores HTTP_PROXY environment variable", func(t *testing.T) {
		var proxyHit atomic.Bool
		proxySrv := newLocalBackend(func(w http.ResponseWriter, _ *http.Request) {
			proxyHit.Store(true)
			w.WriteHeader(http.StatusOK)
		})
		defer proxySrv.Close()
		t.Setenv("HTTP_PROXY", proxySrv.URL)
		t.Setenv("http_proxy", proxySrv.URL)

		backend := newLocalBackend(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		defer backend.Close()

		client, err := NewProtectedHTTPClient(
			config.SSRFConfig{AllowedDomains: []string{"api.openai.com"}},
			2*time.Second,
			WithResolver(fakeResolver{lookup: func(context.Context, string) ([]net.IPAddr, error) {
				return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
			}}),
			withRawDialContext(func(ctx context.Context, network, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, backend.Listener.Addr().String())
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		resp, err := client.Get("http://api.openai.com/direct")
		if err != nil {
			t.Fatalf("direct request failed: %v", err)
		}
		_ = resp.Body.Close()
		if proxyHit.Load() {
			t.Fatal("protected HTTP client must ignore HTTP_PROXY environment variable")
		}
	})

	t.Run("zero timeout preserves streaming support and configures transport header timeout", func(t *testing.T) {
		client, err := NewProtectedHTTPClient(config.SSRFConfig{AllowedDomains: []string{"api.openai.com"}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if client.Timeout != 0 {
			t.Fatalf("client.Timeout=%s, want 0", client.Timeout)
		}
		pt, ok := client.Transport.(*protectedTransport)
		if !ok || pt.base == nil || pt.base.ResponseHeaderTimeout <= 0 || pt.base.TLSHandshakeTimeout <= 0 {
			t.Fatalf("expected transport to configure TLSHandshakeTimeout and ResponseHeaderTimeout")
		}
	})
}

func TestEndpointValidator_ExplicitAllowedCIDROverridesDefaultBlock(t *testing.T) {
	defaultValidator, err := NewEndpointValidator(config.SSRFConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"https://198.18.2.135/v1", "http://127.0.0.1:8080/v1", "http://169.254.169.254/latest"} {
		if err := defaultValidator.ValidateURL(raw); !errors.Is(err, ErrInvalidEndpointURL) {
			t.Fatalf("expected %s blocked by default, got %v", raw, err)
		}
	}

	allowedValidator, err := NewEndpointValidator(config.SSRFConfig{
		AllowedCIDRs: []string{"198.18.0.0/15", "127.0.0.0/8", "169.254.0.0/16"},
		BlockedCIDRs: []string{"169.254.169.254/32"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"https://198.18.2.135/v1", "http://127.0.0.1:8080/v1"} {
		if err := allowedValidator.ValidateURL(raw); err != nil {
			t.Fatalf("expected %s allowed when explicitly in allowedCidrs, got %v", raw, err)
		}
	}
	if err := allowedValidator.ValidateURL("http://169.254.169.254/latest"); !errors.Is(err, ErrInvalidEndpointURL) {
		t.Fatalf("expected blockedCidrs to take precedence over allowedCidrs, got %v", err)
	}
}
