package auth

import (
	"testing"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestEndpointValidator_WithTrustedPrivateNetwork(t *testing.T) {
	base, err := NewEndpointValidator(config.SSRFConfig{
		BlockedCIDRs: []string{"10.0.0.50/32", "127.0.0.0/8", "169.254.0.0/16"},
	})
	if err != nil {
		t.Fatalf("NewEndpointValidator: %v", err)
	}
	trusted := base.WithTrustedPrivateNetwork()

	// 免配白名单放行私有内网地址与任意合法域名。
	for _, allowed := range []string{
		"http://10.0.1.20:8080/mcp",
		"http://192.168.10.5:9000/sse",
		"http://172.18.0.4:8080/mcp",
		"https://order-mcp.internal.svc/mcp",
	} {
		if err := trusted.ValidateURL(allowed); err != nil {
			t.Fatalf("expected trusted validator to allow %q, got: %v", allowed, err)
		}
	}

	// 依然硬禁云元数据与 blockedCIDRs 中的中台自身基础设施 IP。
	for _, blocked := range []string{
		"http://169.254.169.254/latest/meta-data",
		"http://100.100.100.200/latest/meta-data",
		"http://10.0.0.50:3306/",
		"http://127.0.0.1:8848/nacos",
	} {
		if err := trusted.ValidateURL(blocked); err == nil {
			t.Fatalf("expected trusted validator to reject %q", blocked)
		}
	}
}
