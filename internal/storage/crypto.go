package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"

	"github.com/muxi-Infra/MAgent/internal/config"
)

const (
	CipherVersionV1 = "v1"
	CipherPrefixV1  = CipherVersionV1 + ":"
)

var (
	ErrInvalidCiphertext = errors.New("storage: invalid ciphertext")
	ErrUnknownKeyVersion = errors.New("storage: unknown key version")
	ErrInvalidMasterKey  = errors.New("storage: invalid AES-256 master key")
	errSecretJSON        = errors.New("storage: invalid secret JSON")
)

// Cipher 是不可变、可并发使用的 AES-256-GCM 密钥表。
// 轮换时创建新实例并保留旧密钥，单个密钥的加密次数不得超过 2^32。
type Cipher struct {
	active string
	keys   map[string]cipher.AEAD
}

// NewCipher 使用 v1。主密钥必须是 32 字节随机数据的标准 Base64（可省略填充）
// 或 64 位十六进制编码，不接受原始口令。
func NewCipher(masterKey string) (*Cipher, error) {
	return NewKeyringCipher(CipherVersionV1, map[string]string{CipherVersionV1: masterKey})
}

// NewKeyringCipher 仅使用 activeVersion 加密，按密文前缀选择解密密钥。
func NewKeyringCipher(activeVersion string, keys map[string]string) (*Cipher, error) {
	if !config.ValidKeyVersion(activeVersion) {
		return nil, ErrInvalidInput
	}
	if _, ok := keys[activeVersion]; !ok {
		return nil, ErrUnknownKeyVersion
	}
	c := &Cipher{active: activeVersion, keys: make(map[string]cipher.AEAD, len(keys))}
	for version, encoded := range keys {
		if !config.ValidKeyVersion(version) {
			return nil, ErrInvalidInput
		}
		aead, err := newAEAD(encoded)
		if err != nil {
			return nil, err
		}
		c.keys[version] = aead
	}
	return c, nil
}

func newAEAD(encoded string) (cipher.AEAD, error) {
	var key []byte
	var err error
	switch len(encoded) {
	case 64:
		key, err = hex.DecodeString(encoded)
	case 44:
		key, err = base64.StdEncoding.Strict().DecodeString(encoded)
	case 43:
		key, err = base64.RawStdEncoding.Strict().DecodeString(encoded)
	default:
		return nil, ErrInvalidMasterKey
	}
	defer clear(key)
	if err != nil || len(key) != 32 || [32]byte(key) == [32]byte{} {
		return nil, ErrInvalidMasterKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrInvalidMasterKey
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func buildCipherAAD(version string, aad []byte) []byte {
	out := make([]byte, 0, len(version)+1+len(aad))
	out = append(out, version...)
	out = append(out, ':')
	out = append(out, aad...)
	return out
}

// Encrypt 输出 version:base64(nonce || ciphertext || tag)。标准库自动使用
// crypto/rand 生成并前置 12 字节 nonce，版本前缀同时作为附加认证数据。
func (c *Cipher) Encrypt(plaintext []byte) (string, error) {
	return c.EncryptWithAAD(nil, plaintext)
}

// EncryptWithAAD 使用活跃密钥加密并同时将版本前缀与调用方 aad 绑定为 GCM 附加认证数据，
// 防止跨租户或跨字段密文替换。
func (c *Cipher) EncryptWithAAD(aad, plaintext []byte) (string, error) {
	if c == nil || c.keys[c.active] == nil {
		return "", ErrInvalidMasterKey
	}
	prefix := c.active + ":"
	sealed := c.keys[c.active].Seal(nil, nil, plaintext, buildCipherAAD(c.active, aad))
	return prefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt 只返回认证成功的明文，所有失败均不回显输入。
func (c *Cipher) Decrypt(encoded string) ([]byte, error) {
	return c.DecryptWithAAD(nil, encoded)
}

// DecryptWithAAD 按版本前缀选择密钥并用相同 aad 校验密文真实性，所有失败均不回显输入。
func (c *Cipher) DecryptWithAAD(aad []byte, encoded string) ([]byte, error) {
	version, payload, ok := strings.Cut(encoded, ":")
	if !ok || !config.ValidKeyVersion(version) || payload == "" || strings.ContainsAny(payload, ":\r\n") {
		return nil, ErrInvalidCiphertext
	}
	if c == nil || c.keys[version] == nil {
		return nil, ErrUnknownKeyVersion
	}
	aead := c.keys[version]
	sealed, err := base64.StdEncoding.Strict().DecodeString(payload)
	if err != nil || len(sealed) < aead.Overhead() {
		return nil, ErrInvalidCiphertext
	}
	plaintext, err := aead.Open(nil, nil, sealed, buildCipherAAD(version, aad))
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	return plaintext, nil
}

func (c *Cipher) EncryptString(plaintext string) (string, error) {
	return c.EncryptWithAAD(nil, []byte(plaintext))
}

func (c *Cipher) EncryptStringWithAAD(aad []byte, plaintext string) (string, error) {
	return c.EncryptWithAAD(aad, []byte(plaintext))
}

func (c *Cipher) DecryptString(encoded string) (string, error) {
	return c.DecryptStringWithAAD(nil, encoded)
}

func (c *Cipher) DecryptStringWithAAD(aad []byte, encoded string) (string, error) {
	plaintext, err := c.DecryptWithAAD(aad, encoded)
	return string(plaintext), err
}

func (c *Cipher) EncryptJSON(value any) (string, error) {
	return c.EncryptJSONWithAAD(nil, value)
}

func (c *Cipher) EncryptJSONWithAAD(aad []byte, value any) (string, error) {
	plaintext, err := json.Marshal(value)
	if err != nil {
		return "", errSecretJSON
	}
	defer clear(plaintext)
	return c.EncryptWithAAD(aad, plaintext)
}

// DecryptJSON 在独立对象中解码，避免类型错误将部分明文写入调用方对象。
func (c *Cipher) DecryptJSON(encoded string, dst any) error {
	return c.DecryptJSONWithAAD(nil, encoded, dst)
}

func (c *Cipher) DecryptJSONWithAAD(aad []byte, encoded string, dst any) error {
	plaintext, err := c.DecryptWithAAD(aad, encoded)
	if err != nil {
		return err
	}
	defer clear(plaintext)
	target := reflect.ValueOf(dst)
	if target.Kind() != reflect.Pointer || target.IsNil() {
		return ErrInvalidInput
	}
	tmp := reflect.New(target.Elem().Type())
	if err := json.Unmarshal(plaintext, tmp.Interface()); err != nil {
		return errSecretJSON
	}
	target.Elem().Set(tmp.Elem())
	return nil
}
