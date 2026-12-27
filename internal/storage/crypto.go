package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const aes256KeySize = 32

var (
	ErrCryptoInvalidKey        = errors.New("storage: invalid master key")
	ErrCryptoInvalidCiphertext = errors.New("storage: invalid ciphertext format")
	ErrCryptoUnknownKeyVersion = errors.New("storage: unknown key version")
	ErrCryptoDecryptFailed     = errors.New("storage: ciphertext authentication failed")
)

// KeyRing 提供带版本前缀（如 "v1:"）的多版本 AES-256-GCM 凭据加解密与平滑轮换能力。
// 构造完成后内部状态完全只读，可并发安全复用；所有错误均不回显密钥或明文载荷。
type KeyRing struct {
	activeVersion string
	activeCipher  cipher.AEAD
	ciphers       map[string]cipher.AEAD
}

// NewKeyRing 构造多版本 AES-256-GCM 密钥环，要求每把密钥均为精确 32 字节且 activeVersion 存在于 keys 中。
func NewKeyRing(activeVersion string, keys map[string][]byte) (*KeyRing, error) {
	activeVersion = strings.TrimSpace(activeVersion)
	if err := validateCryptoVersion(activeVersion); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: key ring cannot be empty", ErrCryptoInvalidKey)
	}

	ciphers := make(map[string]cipher.AEAD, len(keys))
	for ver, raw := range keys {
		trimmed := strings.TrimSpace(ver)
		if err := validateCryptoVersion(trimmed); err != nil {
			return nil, err
		}
		if _, dup := ciphers[trimmed]; dup {
			return nil, fmt.Errorf("%w: duplicate version %q", ErrCryptoInvalidKey, trimmed)
		}
		if len(raw) != aes256KeySize {
			return nil, fmt.Errorf("%w: key %q must be %d bytes, got %d", ErrCryptoInvalidKey, trimmed, aes256KeySize, len(raw))
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: init cipher %q failed", ErrCryptoInvalidKey, trimmed)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("%w: init gcm %q failed", ErrCryptoInvalidKey, trimmed)
		}
		ciphers[trimmed] = aead
	}

	active, ok := ciphers[activeVersion]
	if !ok {
		return nil, fmt.Errorf("%w: active version %q not found", ErrCryptoInvalidKey, activeVersion)
	}
	return &KeyRing{
		activeVersion: activeVersion,
		activeCipher:  active,
		ciphers:       ciphers,
	}, nil
}

func validateCryptoVersion(ver string) error {
	if ver == "" || len(ver) > 32 {
		return fmt.Errorf("%w: version must be 1..32 characters", ErrCryptoInvalidKey)
	}
	for i := 0; i < len(ver); i++ {
		c := ver[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
		if !ok {
			return fmt.Errorf("%w: invalid version %q", ErrCryptoInvalidKey, ver)
		}
	}
	return nil
}

// ActiveVersion 返回当前写入加密使用的主密钥版本号。
func (r *KeyRing) ActiveVersion() string {
	if r == nil {
		return ""
	}
	return r.activeVersion
}

// Encrypt 使用当前活跃版本主密钥加密 plaintext，返回 "<version>:<base64(nonce||ciphertext||tag)>"。
// aad 用于将密文绑定到所属租户与字段上下文，防跨行/跨租户替换。
func (r *KeyRing) Encrypt(aad, plaintext []byte) (string, error) {
	if r == nil || r.activeCipher == nil {
		return "", fmt.Errorf("%w: nil key ring", ErrCryptoInvalidKey)
	}
	nonceSize := r.activeCipher.NonceSize()
	buf := make([]byte, nonceSize, nonceSize+len(plaintext)+r.activeCipher.Overhead())
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("storage: generate nonce failed: %w", err)
	}
	sealed := r.activeCipher.Seal(buf, buf, plaintext, aad)
	return r.activeVersion + ":" + base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt 解析 "<version>:<base64>" 密文前缀并按对应版本解密与校验 AAD，错误不回显密文或明文。
func (r *KeyRing) Decrypt(aad []byte, encoded string) ([]byte, error) {
	if r == nil || len(r.ciphers) == 0 {
		return nil, fmt.Errorf("%w: nil key ring", ErrCryptoInvalidKey)
	}
	ver, payloadB64, ok := strings.Cut(encoded, ":")
	if !ok || ver == "" || payloadB64 == "" {
		return nil, ErrCryptoInvalidCiphertext
	}
	if err := validateCryptoVersion(ver); err != nil {
		return nil, ErrCryptoInvalidCiphertext
	}
	aead, exists := r.ciphers[ver]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrCryptoUnknownKeyVersion, ver)
	}
	raw, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, ErrCryptoInvalidCiphertext
	}
	nonceSize := aead.NonceSize()
	if len(raw) < nonceSize+aead.Overhead() {
		return nil, ErrCryptoInvalidCiphertext
	}
	plain, err := aead.Open(nil, raw[:nonceSize], raw[nonceSize:], aad)
	if err != nil {
		return nil, ErrCryptoDecryptFailed
	}
	if plain == nil {
		return []byte{}, nil
	}
	return plain, nil
}

// EncryptString 加密字符串明文。
func (r *KeyRing) EncryptString(aad []byte, plaintext string) (string, error) {
	return r.Encrypt(aad, []byte(plaintext))
}

// DecryptString 解密字符串密文。
func (r *KeyRing) DecryptString(aad []byte, encoded string) (string, error) {
	raw, err := r.Decrypt(aad, encoded)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// EncryptJSON 将结构体/映射序列化为 JSON 后整体加密。
func (r *KeyRing) EncryptJSON(aad []byte, v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("storage: marshal secret payload failed")
	}
	return r.Encrypt(aad, raw)
}

// DecryptJSON 解密并反序列化 JSON 载荷，失败时不暴露敏感内容。
func (r *KeyRing) DecryptJSON(aad []byte, encoded string, dst any) error {
	raw, err := r.Decrypt(aad, encoded)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("storage: unmarshal secret payload failed")
	}
	return nil
}
