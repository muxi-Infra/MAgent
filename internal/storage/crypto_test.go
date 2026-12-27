package storage

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func testKeyBytes(fill byte) []byte {
	return bytes.Repeat([]byte{fill}, 32)
}

func TestKeyRingEncryptDecryptAndNonceRandomness(t *testing.T) {
	ring, err := NewKeyRing("v1", map[string][]byte{"v1": testKeyBytes(0x11)})
	if err != nil {
		t.Fatalf("NewKeyRing 失败: %v", err)
	}
	aad := []byte("platform_apps:app-1:provider_configs")
	plain := "sk-live-super-secret-value"

	ct1, err := ring.EncryptString(aad, plain)
	if err != nil {
		t.Fatalf("EncryptString #1 失败: %v", err)
	}
	ct2, err := ring.EncryptString(aad, plain)
	if err != nil {
		t.Fatalf("EncryptString #2 失败: %v", err)
	}
	if !strings.HasPrefix(ct1, "v1:") || !strings.HasPrefix(ct2, "v1:") {
		t.Fatalf("密文缺少 v1: 前缀: ct1=%q ct2=%q", ct1, ct2)
	}
	if ct1 == ct2 {
		t.Fatal("相同明文两次加密不应产出相同密文（nonce 未随机化）")
	}
	if strings.Contains(ct1, plain) {
		t.Fatal("密文包含明文片段")
	}

	got, err := ring.DecryptString(aad, ct1)
	if err != nil {
		t.Fatalf("DecryptString 失败: %v", err)
	}
	if got != plain {
		t.Fatalf("DecryptString = %q, want %q", got, plain)
	}

	// 空字符串加密解密也应正常工作并带版本前缀。
	emptyCT, err := ring.EncryptString(aad, "")
	if err != nil || !strings.HasPrefix(emptyCT, "v1:") {
		t.Fatalf("空明文加密异常: ct=%q err=%v", emptyCT, err)
	}
	emptyGot, err := ring.DecryptString(aad, emptyCT)
	if err != nil || emptyGot != "" {
		t.Fatalf("空明文解密异常: got=%q err=%v", emptyGot, err)
	}
}

func TestKeyRingMultiVersionRotation(t *testing.T) {
	k1 := testKeyBytes(0x11)
	k2 := testKeyBytes(0x22)
	aad := []byte("platform_sandbox_accounts:acc-1:api_key")

	ringV1, err := NewKeyRing("v1", map[string][]byte{"v1": k1})
	if err != nil {
		t.Fatal(err)
	}
	ctV1, err := ringV1.EncryptString(aad, "sb-secret-v1")
	if err != nil {
		t.Fatal(err)
	}

	// 轮换到 v2：能解旧 v1 密文，新写入带 v2: 前缀。
	ringV2, err := NewKeyRing("v2", map[string][]byte{"v1": k1, "v2": k2})
	if err != nil {
		t.Fatal(err)
	}
	if ringV2.ActiveVersion() != "v2" {
		t.Fatalf("ActiveVersion = %q, want v2", ringV2.ActiveVersion())
	}
	gotOld, err := ringV2.DecryptString(aad, ctV1)
	if err != nil || gotOld != "sb-secret-v1" {
		t.Fatalf("v2 密钥环解密旧 v1 密文失败: got=%q err=%v", gotOld, err)
	}

	ctV2, err := ringV2.EncryptString(aad, "sb-secret-v2")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ctV2, "v2:") {
		t.Fatalf("轮换后新密文应带 v2: 前缀, got=%q", ctV2)
	}
	gotNew, err := ringV2.DecryptString(aad, ctV2)
	if err != nil || gotNew != "sb-secret-v2" {
		t.Fatalf("v2 密钥环解密新 v2 密文失败: got=%q err=%v", gotNew, err)
	}

	// 仅保留 v2 密钥时解密旧 v1 密文应返回 ErrCryptoUnknownKeyVersion。
	ringOnlyV2, err := NewKeyRing("v2", map[string][]byte{"v2": k2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ringOnlyV2.DecryptString(aad, ctV1); !errors.Is(err, ErrCryptoUnknownKeyVersion) {
		t.Fatalf("期望 ErrCryptoUnknownKeyVersion, got=%v", err)
	}
}

func TestKeyRingFailurePathsAndSecretRedaction(t *testing.T) {
	if _, err := NewKeyRing("v1", nil); !errors.Is(err, ErrCryptoInvalidKey) {
		t.Fatalf("空密钥环应返回 ErrCryptoInvalidKey, got=%v", err)
	}
	if _, err := NewKeyRing("v1", map[string][]byte{"v1": []byte("short")}); !errors.Is(err, ErrCryptoInvalidKey) {
		t.Fatalf("短密钥应返回 ErrCryptoInvalidKey, got=%v", err)
	}
	if _, err := NewKeyRing("v2", map[string][]byte{"v1": testKeyBytes(0x11)}); !errors.Is(err, ErrCryptoInvalidKey) {
		t.Fatalf("缺失 activeVersion 应返回 ErrCryptoInvalidKey, got=%v", err)
	}
	if _, err := NewKeyRing("v1:bad", map[string][]byte{"v1:bad": testKeyBytes(0x11)}); !errors.Is(err, ErrCryptoInvalidKey) {
		t.Fatalf("含冒号版本名应返回 ErrCryptoInvalidKey, got=%v", err)
	}

	ring, err := NewKeyRing("v1", map[string][]byte{"v1": testKeyBytes(0x33)})
	if err != nil {
		t.Fatal(err)
	}
	aad := []byte("platform_apps:app-a:mcp_configs")
	ct, err := ring.EncryptString(aad, "secret-token-xyz")
	if err != nil {
		t.Fatal(err)
	}

	// AAD 不匹配（跨租户替换密文）必须失败。
	if _, err := ring.DecryptString([]byte("platform_apps:app-b:mcp_configs"), ct); !errors.Is(err, ErrCryptoDecryptFailed) {
		t.Fatalf("跨租户 AAD 不匹配应返回 ErrCryptoDecryptFailed, got=%v", err)
	}

	// 篡改密文最后一个字节必须失败。
	ver, payloadB64, _ := strings.Cut(ct, ":")
	raw, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xFF
	tampered := ver + ":" + base64.StdEncoding.EncodeToString(raw)
	if _, err := ring.DecryptString(aad, tampered); !errors.Is(err, ErrCryptoDecryptFailed) {
		t.Fatalf("篡改密文应返回 ErrCryptoDecryptFailed, got=%v", err)
	}

	// 缺少版本前缀、坏 Base64、截断密文必须返回 ErrCryptoInvalidCiphertext，且不回显输入载荷。
	badToken := "SENSITIVE_BAD_PAYLOAD_999"
	for _, bad := range []string{"", "no-prefix-" + badToken, "v1:", ":abc", "v1:!!!not-base64-" + badToken, "v1:" + base64.StdEncoding.EncodeToString([]byte("short"))} {
		_, err := ring.DecryptString(aad, bad)
		if !errors.Is(err, ErrCryptoInvalidCiphertext) {
			t.Fatalf("Decrypt(%q) = %v, want ErrCryptoInvalidCiphertext", bad, err)
		}
		if strings.Contains(err.Error(), badToken) {
			t.Fatalf("错误信息泄露了密文/载荷内容: %v", err)
		}
	}
}

func TestKeyRingEncryptDecryptJSON(t *testing.T) {
	ring, err := NewKeyRing("v1", map[string][]byte{"v1": testKeyBytes(0x44)})
	if err != nil {
		t.Fatal(err)
	}
	aad := []byte("platform_apps:app-1:provider_configs")
	in := map[string]ProviderCredential{
		"openai": {APIKey: "sk-123", BaseURL: "https://api.deepseek.com/v1"},
	}

	enc, err := ring.EncryptJSON(aad, in)
	if err != nil {
		t.Fatalf("EncryptJSON 失败: %v", err)
	}
	if strings.Contains(enc, "sk-123") {
		t.Fatal("EncryptJSON 结果包含明文密钥")
	}

	var out map[string]ProviderCredential
	if err := ring.DecryptJSON(aad, enc, &out); err != nil {
		t.Fatalf("DecryptJSON 失败: %v", err)
	}
	if out["openai"].APIKey != "sk-123" || out["openai"].BaseURL != "https://api.deepseek.com/v1" {
		t.Fatalf("DecryptJSON 结果不匹配: %+v", out)
	}
}
