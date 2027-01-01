package security

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const devSecret54 = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func signToken(t *testing.T, secret string, method jwt.SigningMethod, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	s, err := tok.SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func TestJWTVerifierHS384AndRejections(t *testing.T) {
	v, err := NewJWTVerifier(devSecret54, "ecommerce")
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}

	tok := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "alice",
		"iss":  "ecommerce",
		"role": "ADMIN",
		"uid":  int64(7),
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	claims, err := v.Verify(tok)
	if err != nil {
		t.Fatalf("verify valid HS384 token: %v", err)
	}
	if claims.Subject != "alice" || claims.Role != "ADMIN" || !claims.HasUserID || claims.UserID != 7 {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Wrong issuer rejected.
	badIss := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "alice",
		"iss": "other",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	if _, err := v.Verify(badIss); err == nil {
		t.Fatalf("expected wrong issuer to fail")
	}

	// None algorithm rejected.
	noneTok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": "alice",
		"iss": "ecommerce",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	noneStr, err := noneTok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatalf("sign none token: %v", err)
	}
	if _, err := v.Verify(noneStr); err == nil {
		t.Fatalf("expected alg=none to fail")
	}
}

func TestMiddlewareIgnoresForgedHeadersAndReturnsExactEnvelopes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	v, _ := NewJWTVerifier(devSecret54, "ecommerce")

	r := gin.New()
	r.Use(AuthParser(func() *JWTVerifier { return v }))
	r.POST("/admin", RequireRole("ADMIN"), func(c *gin.Context) { c.Status(http.StatusOK) })

	// Forged X-Auth-Role without Bearer token -> 401.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/admin", nil)
	req.Header.Set("X-Auth-Role", "ADMIN")
	req.Header.Set("X-Auth-User", "mallory")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for forged headers, got %d (%s)", w.Code, w.Body.String())
	}

	// Valid USER token -> 403.
	userTok := signToken(t, devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "bob",
		"iss":  "ecommerce",
		"role": "USER",
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	w2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/admin", nil)
	req2.Header.Set("Authorization", "Bearer "+userTok)
	r.ServeHTTP(w2, req2)
	if w2.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for USER on ADMIN route, got %d (%s)", w2.Code, w2.Body.String())
	}
}
