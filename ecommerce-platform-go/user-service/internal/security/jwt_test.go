package security

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	devSecret54  = "dev-only-signing-key-not-used-anywhere-else-0123456789"  // 54 bytes -> HS384
	testSecret55 = "test-only-signing-key-not-used-anywhere-else-0123456789" // 55 bytes -> HS384
)

func decodeJWTHeader(t *testing.T, tok string) map[string]any {
	t.Helper()
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT parts, got %d", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var hdr map[string]any
	if err := json.Unmarshal(raw, &hdr); err != nil {
		t.Fatalf("unmarshal header: %v", err)
	}
	return hdr
}

func TestAlgorithmSelectionByRawByteLength(t *testing.T) {
	if len([]byte(devSecret54)) != 54 {
		t.Fatalf("devSecret length = %d, want 54", len([]byte(devSecret54)))
	}
	if len([]byte(testSecret55)) != 55 {
		t.Fatalf("testSecret length = %d, want 55", len([]byte(testSecret55)))
	}

	cases := []struct {
		name    string
		secret  string
		wantAlg string
	}{
		{"32 bytes HS256", strings.Repeat("k", 32), "HS256"},
		{"47 bytes HS256", strings.Repeat("k", 47), "HS256"},
		{"48 bytes HS384", strings.Repeat("k", 48), "HS384"},
		{"54 byte dev secret HS384", devSecret54, "HS384"},
		{"55 byte test secret HS384", testSecret55, "HS384"},
		{"63 bytes HS384", strings.Repeat("k", 63), "HS384"},
		{"64 bytes HS512", strings.Repeat("k", 64), "HS512"},
		{"80 bytes HS512", strings.Repeat("k", 80), "HS512"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := NewJWTManager(tc.secret, "ecommerce", 60)
			if err != nil {
				t.Fatalf("NewJWTManager: %v", err)
			}
			if mgr.Algorithm() != tc.wantAlg {
				t.Fatalf("Algorithm() = %q, want %q", mgr.Algorithm(), tc.wantAlg)
			}

			tok, err := mgr.Generate(42, "alice", "USER")
			if err != nil {
				t.Fatalf("Generate: %v", err)
			}
			hdr := decodeJWTHeader(t, tok)
			if hdr["alg"] != tc.wantAlg {
				t.Errorf("JWT header alg = %v, want %q", hdr["alg"], tc.wantAlg)
			}

			got, err := mgr.Verify(tok)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if got.Username != "alice" || got.UserID != 42 || got.Role != "USER" {
				t.Errorf("unexpected claims: %+v", got)
			}
		})
	}
}

func TestVerifyRejectsAlgNoneWrongIssuerAndExpired(t *testing.T) {
	mgr, err := NewJWTManager(devSecret54, "ecommerce", 60)
	if err != nil {
		t.Fatalf("NewJWTManager: %v", err)
	}

	// 1. alg=none
	noneTok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub":  "mallory",
		"iss":  "ecommerce",
		"role": "ADMIN",
		"uid":  1,
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	signedNone, err := noneTok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatalf("sign none token: %v", err)
	}
	if _, err := mgr.Verify(signedNone); err == nil {
		t.Error("expected alg=none token to be rejected")
	}

	// 2. Wrong issuer
	wrongIssMgr, _ := NewJWTManager(devSecret54, "other-issuer", 60)
	wrongIssTok, _ := wrongIssMgr.Generate(1, "alice", "USER")
	if _, err := mgr.Verify(wrongIssTok); err == nil {
		t.Error("expected wrong issuer token to be rejected")
	}

	// 3. Expired token
	expTok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "alice",
		"iss":  "ecommerce",
		"role": "USER",
		"uid":  1,
		"iat":  time.Now().Add(-2 * time.Hour).Unix(),
		"exp":  time.Now().Add(-time.Minute).Unix(),
	})
	signedExp, _ := expTok.SignedString([]byte(devSecret54))
	if _, err := mgr.Verify(signedExp); err == nil {
		t.Error("expected expired token to be rejected")
	}

	// 4. Missing exp claim
	noExpTok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "alice",
		"iss":  "ecommerce",
		"role": "USER",
		"uid":  1,
		"iat":  time.Now().Unix(),
	})
	signedNoExp, _ := noExpTok.SignedString([]byte(devSecret54))
	if _, err := mgr.Verify(signedNoExp); err == nil {
		t.Error("expected token without exp to be rejected")
	}

	// 5. Cross-HMAC verification works (HS256 signed with same raw secret accepted by verifier)
	hs256Tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  "bob",
		"iss":  "ecommerce",
		"role": "ADMIN",
		"uid":  99,
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	signed256, _ := hs256Tok.SignedString([]byte(devSecret54))
	user, err := mgr.Verify(signed256)
	if err != nil {
		t.Fatalf("expected HS256 token with valid key to verify: %v", err)
	}
	if user.Username != "bob" || user.UserID != 99 || user.Role != "ADMIN" {
		t.Errorf("unexpected verified user: %+v", user)
	}
}
