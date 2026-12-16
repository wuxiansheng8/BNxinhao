package exchange

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
)

// SignPayload 支持币安 HMAC-SHA256（小写 hex）与 Ed25519（Base64 签名）两种官方签名算法。
func SignPayload(keyType, secret, payload string) (string, error) {
	kt := strings.ToUpper(strings.TrimSpace(keyType))
	if kt == "ED25519" {
		priv, err := parseEd25519PrivateKey(secret)
		if err != nil {
			return "", err
		}
		sig := ed25519.Sign(priv, []byte(payload))
		return base64.StdEncoding.EncodeToString(sig), nil
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func parseEd25519PrivateKey(raw string) (ed25519.PrivateKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("Ed25519 私钥为空")
	}
	var derBytes []byte
	if strings.Contains(trimmed, "BEGIN") {
		block, _ := pem.Decode([]byte(trimmed))
		if block == nil {
			return nil, errors.New("无法解析 Ed25519 PEM 格式私钥")
		}
		derBytes = block.Bytes
	} else {
		b, err := base64.StdEncoding.DecodeString(trimmed)
		if err != nil {
			return nil, fmt.Errorf("Ed25519 Base64 解码失败: %w", err)
		}
		derBytes = b
	}

	parsed, err := x509.ParsePKCS8PrivateKey(derBytes)
	if err != nil {
		if len(derBytes) == ed25519.SeedSize {
			return ed25519.NewKeyFromSeed(derBytes), nil
		}
		if len(derBytes) == ed25519.PrivateKeySize {
			return ed25519.PrivateKey(derBytes), nil
		}
		return nil, fmt.Errorf("解析 Ed25519 PKCS8 私钥失败: %w", err)
	}
	priv, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("提供的私钥不是 Ed25519 类型")
	}
	return priv, nil
}
