package storage

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

const testKey = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

func testCipher(t *testing.T) *Cipher {
	t.Helper()
	c, err := NewCipher(testKey)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func checkError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func noSecrets(t *testing.T, text string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if secret != "" && strings.Contains(text, secret) {
			t.Fatal("unexpected secret in output")
		}
	}
}

func TestCipherRoundTripAndRotation(t *testing.T) {
	old := testCipher(t)
	const secret = "private credential #1"
	legacy, err := old.EncryptString(secret)
	checkError(t, err, nil)
	another, err := old.EncryptString(secret)
	checkError(t, err, nil)
	decode := func(s string) []byte {
		t.Helper()
		if !strings.HasPrefix(s, CipherPrefixV1) {
			t.Fatal("missing v1 prefix")
		}
		buf, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, CipherPrefixV1))
		checkError(t, err, nil)
		if len(buf) != 12+len(secret)+16 {
			t.Fatal("incorrect nonce or tag size")
		}
		return buf
	}
	if bytes.Equal(decode(legacy)[:12], decode(another)[:12]) {
		t.Fatal("reused nonce")
	}
	noSecrets(t, legacy, secret, testKey)
	raw, err := hex.DecodeString(testKey)
	checkError(t, err, nil)
	for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding} {
		keys := map[string]string{"v1": encoding.EncodeToString(raw), "v2": encoding.EncodeToString(bytes.Repeat([]byte{7}, 32))}
		ring, err := NewKeyringCipher("v2", keys)
		checkError(t, err, nil)
		clear(keys)
		got, err := ring.DecryptString(legacy)
		if err != nil || got != secret {
			t.Fatal("legacy decryption failed", err)
		}
		current, err := ring.EncryptString(secret)
		checkError(t, err, nil)
		if !strings.HasPrefix(current, "v2:") {
			t.Fatal("rotation did not change prefix")
		}
		got, err = ring.DecryptString(current)
		if err != nil || got != secret {
			t.Fatal("active key decryption failed", err)
		}
		_, err = old.DecryptString(current)
		checkError(t, err, ErrUnknownKeyVersion)
		noSecrets(t, err.Error(), secret, testKey, current)
	}
}

func TestCipherRejectsMalformedInput(t *testing.T) {
	for _, bad := range []string{"", "secret-weak-key", strings.Repeat("0", 64), strings.Repeat("!", 64),
		strings.Repeat("x", 32), base64.StdEncoding.EncodeToString(make([]byte, 31))} {
		_, err := NewCipher(bad)
		checkError(t, err, ErrInvalidMasterKey)
		noSecrets(t, err.Error(), bad)
	}
	for _, version := range []string{"", "bad:key", "bad version", "v1\n"} {
		_, err := NewKeyringCipher(version, map[string]string{version: testKey})
		checkError(t, err, ErrInvalidInput)
		_, err = NewKeyringCipher("v1", map[string]string{"v1": testKey, version: testKey})
		checkError(t, err, ErrInvalidInput)
	}
	_, err := NewKeyringCipher("v2", map[string]string{"v1": testKey})
	checkError(t, err, ErrUnknownKeyVersion)
	ring, err := NewKeyringCipher("v1", map[string]string{"v1": testKey, "v2": testKey})
	checkError(t, err, nil)
	encoded, err := ring.EncryptString("leak-test")
	checkError(t, err, nil)
	payload := strings.TrimPrefix(encoded, "v1:")
	buf, err := base64.StdEncoding.DecodeString(payload)
	checkError(t, err, nil)
	buf[len(buf)-1] ^= 1
	for _, bad := range []string{"", "v1:", "v1:!!!!", payload, ":" + payload, "v 1:" + payload, "v2:" + payload,
		encoded[:len(encoded)-4], "v1:YWJj", encoded + "\n", "v1:" + base64.StdEncoding.EncodeToString(buf)} {
		got, err := ring.DecryptString(bad)
		checkError(t, err, ErrInvalidCiphertext)
		if got != "" {
			t.Fatal("returned unauthenticated plaintext")
		}
		noSecrets(t, err.Error(), testKey, payload, "leak-test")
	}
}

func TestCipherJSON(t *testing.T) {
	c := testCipher(t)
	cred := ProviderCredential{APIKey: "buried-secret", BaseURL: "https://example.com"}
	encoded, err := c.EncryptJSON(cred)
	checkError(t, err, nil)
	var got ProviderCredential
	checkError(t, c.DecryptJSON(encoded, &got), nil)
	if got != cred {
		t.Fatal("JSON round trip failed")
	}
	_, err = c.EncryptJSON(map[string]any{"buried-secret": make(chan int)})
	checkError(t, err, errSecretJSON)
	noSecrets(t, err.Error(), cred.APIKey)
	var dst struct {
		Key   string
		Value int
	}
	for _, data := range []string{"buried-secret", `{"Key":"buried-secret","Value":"wrong type"}`} {
		encrypted, err := c.EncryptString(data)
		checkError(t, err, nil)
		err = c.DecryptJSON(encrypted, &dst)
		checkError(t, err, errSecretJSON)
		noSecrets(t, err.Error(), cred.APIKey, encrypted, data, testKey)
		if dst.Key != "" {
			t.Fatal("partially decoded secret leaked into destination")
		}
	}
}

func TestBuildAppViewSanitizesLegacyBaseURL(t *testing.T) {
	for raw, want := range map[string]string{
		"https://user:pass@example.com/v1":                         "https://example.com/v1",
		"https://example.com/v1?api_key=secret":                    "https://example.com/v1",
		"http://user:pass@example.com:8080/v1?token=secret#secret": "http://example.com:8080/v1",
		"https://example.com/v1?#secret":                           "https://example.com/v1",
		"https://example.com/v1%2Fchat":                            "https://example.com/v1%2Fchat",
		"ftp://example.com/secret":                                 "",
		"https:///secret":                                          "",
		"https://example.com/%zzsecret":                            "",
		"https://example.com/\nsecret":                             "",
	} {
		app := App{ProviderConfigs: map[string]ProviderCredential{"p": {APIKey: "secret", BaseURL: raw}}}
		view := BuildAppView(app)
		if got := view.ProviderConfigs["p"]; got.BaseURL != want || !got.HasAPIKey || app.ProviderConfigs["p"].BaseURL != raw {
			t.Fatal("incorrect endpoint redaction")
		}
		data, err := json.Marshal(view)
		checkError(t, err, nil)
		noSecrets(t, string(data), "user:pass", "secret", "api_key=", "token=")
	}
}

func TestBuildAppView(t *testing.T) {
	id := int64(12)
	app := App{
		AppID: "a", TokenHash: "hash-secret", ActiveConfigID: &id,
		ProviderConfigs: map[string]ProviderCredential{"p": {APIKey: "key-secret", BaseURL: "https://example.com"}},
		MCPConfigs:      map[string]MCPCredential{"m": {BearerToken: "token-secret", Headers: map[string]string{"Z": "header-secret", "A": "other-secret"}}, "empty": {}},
		AppPolicy:       AppPolicy{AllowedModels: []string{"p/m"}, AllowedNacosGroups: []string{"a"}},
	}
	v := BuildAppView(app)
	data, err := json.Marshal(v)
	checkError(t, err, nil)
	noSecrets(t, string(data), "hash-secret", "token-secret", "key-secret", "header-secret", "other-secret")
	if !v.ProviderConfigs["p"].HasAPIKey || v.ProviderConfigs["p"].BaseURL != "https://example.com" ||
		!v.MCPConfigs["m"].HasBearerToken || !slices.Equal(v.MCPConfigs["m"].HeaderKeys, []string{"A", "Z"}) ||
		v.MCPConfigs["empty"].HasBearerToken || v.MCPConfigs["empty"].HeaderKeys == nil {
		t.Fatal("incorrect credential metadata")
	}
	v.AllowedModels[0], v.AllowedNacosGroups[0], *v.ActiveConfigID = "changed", "changed", 99
	if app.AllowedModels[0] != "p/m" || app.AllowedNacosGroups[0] != "a" || id != 12 {
		t.Fatal("view aliases original app")
	}
	empty := BuildAppView(App{})
	if empty.AllowedModels == nil || empty.AllowedNacosGroups == nil ||
		empty.ProviderConfigs == nil || empty.MCPConfigs == nil {
		t.Fatal("empty view should have non-nil collections")
	}
}

func TestCipherAADPreventsCrossTenantSubstitution(t *testing.T) {
	c := testCipher(t)
	aadA := aadProviderConfigs("app-a")
	aadB := aadProviderConfigs("app-b")
	ct, err := c.EncryptStringWithAAD(aadA, "sk-tenant-a")
	checkError(t, err, nil)

	got, err := c.DecryptStringWithAAD(aadA, ct)
	checkError(t, err, nil)
	if got != "sk-tenant-a" {
		t.Fatalf("got %q, want sk-tenant-a", got)
	}
	// 跨租户或缺少 AAD 均必须认证失败。
	if _, err := c.DecryptStringWithAAD(aadB, ct); !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("cross-tenant AAD = %v, want ErrInvalidCiphertext", err)
	}
	if _, err := c.DecryptString(ct); !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("missing AAD = %v, want ErrInvalidCiphertext", err)
	}
}
