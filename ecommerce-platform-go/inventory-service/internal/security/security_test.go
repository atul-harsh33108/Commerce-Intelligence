package security

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ecommerce/inventory-service/internal/dto"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const devSecret54 = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func signToken(t *testing.T, secret string, method jwt.SigningMethod, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	signed, err := tok.SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return signed
}

func TestJWTVerifierSupportsHS256HS384HS512AndRejectsInvalid(t *testing.T) {
	v, err := NewJWTVerifier(devSecret54, "ecommerce")
	if err != nil {
		t.Fatalf("NewJWTVerifier: %v", err)
	}
	exp := time.Now().Add(time.Hour).Unix()

	for _, tc := range []struct {
		name   string
		method jwt.SigningMethod
	}{
		{"HS256", jwt.SigningMethodHS256},
		{"HS384", jwt.SigningMethodHS384},
		{"HS512", jwt.SigningMethodHS512},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tok := signToken(t, devSecret54, tc.method, jwt.MapClaims{
				"sub":  "alice",
				"iss":  "ecommerce",
				"role": "USER",
				"uid":  int64(42),
				"exp":  exp,
			})
			c, err := v.Verify(tok)
			if err != nil {
				t.Fatalf("expected valid %s token: %v", tc.name, err)
			}
			if c.Subject != "alice" || c.Role != "USER" || c.UserID != 42 || !c.HasUserID {
				t.Fatalf("unexpected claims: %+v", c)
			}
		})
	}

	// Wrong issuer
	badIss := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "alice", "iss": "wrong", "role": "USER", "exp": exp,
	})
	if _, err := v.Verify(badIss); err == nil {
		t.Fatal("expected wrong issuer to fail")
	}

	// Expired
	expired := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "alice", "iss": "ecommerce", "role": "USER", "exp": time.Now().Add(-time.Minute).Unix(),
	})
	if _, err := v.Verify(expired); err == nil {
		t.Fatal("expected expired token to fail")
	}

	// alg: none
	noneTok, err := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": "alice", "iss": "ecommerce", "role": "ADMIN", "exp": exp,
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatalf("sign none token: %v", err)
	}
	if _, err := v.Verify(noneTok); err == nil {
		t.Fatal("expected alg=none to fail")
	}
}

func TestMiddlewareIgnoresForgedXAuthHeadersAndReturnsExactEnvelopes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	v, _ := NewJWTVerifier(devSecret54, "ecommerce")

	r := gin.New()
	r.Use(AuthParser(func() *JWTVerifier { return v }))
	r.GET("/admin", RequireRole("ADMIN"), func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// Forged X-Auth-Role without Bearer token -> 401
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.Header.Set("X-Auth-Role", "ADMIN")
	req.Header.Set("X-Auth-User", "root")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", w.Code)
	}
	var e401 dto.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &e401); err != nil {
		t.Fatalf("unmarshal 401: %v", err)
	}
	if e401.Message != MsgUnauthorized {
		t.Fatalf("unexpected 401 message: %q", e401.Message)
	}

	// Valid USER token -> 403
	userTok := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "bob", "iss": "ecommerce", "role": "USER", "exp": time.Now().Add(time.Hour).Unix(),
	})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	req.Header.Set("X-Auth-Role", "ADMIN")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", w.Code)
	}
	var e403 dto.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &e403); err != nil {
		t.Fatalf("unmarshal 403: %v", err)
	}
	if e403.Message != MsgForbidden {
		t.Fatalf("unexpected 403 message: %q", e403.Message)
	}
}
