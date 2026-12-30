package signer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

func Sign(secret string, payload []byte) string {
	signature := hmac.New(sha256.New, []byte(secret))
	_, _ = signature.Write(payload)
	return "sha256=" + hex.EncodeToString(signature.Sum(nil))
}
