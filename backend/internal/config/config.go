package config

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// Config 保存进程启动级基础配置（业务策略与 API Key 保存在 SQLite 中）。
type Config struct {
	Port          string
	DataDir       string
	DBPath        string
	MasterKeyHex  string
	JWTSecret     string
	InitAdminUser string
	InitAdminPass string
	SQLiteSync    string // NORMAL 或 FULL（可在实机压测后通过环境变量切换）
}

// LoadFromEnv 从环境变量加载运行配置，并确保数据目录与默认密钥就绪。
func LoadFromEnv() (*Config, error) {
	port := strings.TrimSpace(os.Getenv("WEB_PORT"))
	if port == "" {
		port = "8080"
	}
	dataDir := strings.TrimSpace(os.Getenv("DATA_DIR"))
	if dataDir == "" {
		dataDir = "./data"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("创建数据目录失败: %w", err)
	}
	dbPath := filepath.Join(dataDir, "sniper.db")

	masterKey := strings.TrimSpace(os.Getenv("MASTER_KEY"))
	if masterKey == "" {
		keyFile := filepath.Join(dataDir, ".master.key")
		if b, err := os.ReadFile(keyFile); err == nil && len(strings.TrimSpace(string(b))) > 0 {
			masterKey = strings.TrimSpace(string(b))
		} else {
			buf := make([]byte, 32)
			if _, err := rand.Read(buf); err != nil {
				return nil, fmt.Errorf("生成主密钥失败: %w", err)
			}
			masterKey = base64.StdEncoding.EncodeToString(buf)
			if err := os.WriteFile(keyFile, []byte(masterKey), 0o600); err != nil {
				return nil, fmt.Errorf("持久化主密钥失败: %w", err)
			}
		}
	}

	jwtSecret := strings.TrimSpace(os.Getenv("JWT_SECRET"))
	if jwtSecret == "" {
		// 由主密钥派生独立 JWT Secret，重启后会话依然有效且不混用原密钥
		sum := sha256.Sum256([]byte("jwt-derive:" + masterKey))
		jwtSecret = base64.StdEncoding.EncodeToString(sum[:])
	}

	adminUser := strings.TrimSpace(os.Getenv("ADMIN_USER"))
	if adminUser == "" {
		adminUser = "admin"
	}
	adminPass := os.Getenv("ADMIN_PASS")
	if adminPass == "" {
		adminPass = "admin123456"
	}

	sqliteSync := strings.ToUpper(strings.TrimSpace(os.Getenv("SQLITE_SYNCHRONOUS")))
	if sqliteSync != "FULL" {
		sqliteSync = "NORMAL"
	}

	return &Config{
		Port:          port,
		DataDir:       dataDir,
		DBPath:        dbPath,
		MasterKeyHex:  masterKey,
		JWTSecret:     jwtSecret,
		InitAdminUser: adminUser,
		InitAdminPass: adminPass,
		SQLiteSync:    sqliteSync,
	}, nil
}

func deriveAESKey(masterKey string) []byte {
	sum := sha256.Sum256([]byte(masterKey))
	return sum[:]
}

// EncryptSecret 使用 AES-256-GCM 加密敏感凭证。
func EncryptSecret(masterKey, plaintext string) (string, error) {
	if plaintext == "" {
		return "", nil
	}
	block, err := aes.NewCipher(deriveAESKey(masterKey))
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	ciphertext := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return "enc:" + base64.StdEncoding.EncodeToString(ciphertext), nil
}

// DecryptSecret 解密存储的敏感凭证。
func DecryptSecret(masterKey, encoded string) (string, error) {
	if encoded == "" {
		return "", nil
	}
	if !strings.HasPrefix(encoded, "enc:") {
		return encoded, nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(encoded, "enc:"))
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(deriveAESKey(masterKey))
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", errors.New("密文长度无效")
	}
	nonce, ct := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	pt, err := gcm.Open(nil, nonce, ct, nil)
	if err != nil {
		return "", err
	}
	return string(pt), nil
}

// MaskSecret 返回脱敏显示掩码，确保前端与日志永不出现明文 Secret。
func MaskSecret(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "****" + s[len(s)-4:]
}

// HashPassword 生成 bcrypt 密码哈希。
func HashPassword(password string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// CheckPassword 校验 bcrypt 密码哈希。
func CheckPassword(hash, password string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}
