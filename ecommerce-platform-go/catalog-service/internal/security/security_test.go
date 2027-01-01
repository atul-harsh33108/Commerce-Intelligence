package security

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const testSecret = "test-only-signing-key-not-used-anywhere-else-0123456789" // 55 bytes -> HS384

func signTestToken(t *testing.T, secret string, method jwt.SigningMethod, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	s, err := tok.SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func TestJWTVerifierAlgorithmsAndValidation(t *testing.T) {
	v, err := NewJWTVerifier(testSecret, "ecommerce")
	if err != nil {
		t.Fatalf("NewJWTVerifier: %v", err)
	}
	now := time.Now()
	for _, alg := range []jwt.SigningMethod{jwt.SigningMethodHS256, jwt.SigningMethodHS384, jwt.SigningMethodHS512} {
		tok := signTestToken(t, testSecret, alg, jwt.MapClaims{
			"sub":  "admin",
			"iss":  "ecommerce",
			"role": "ADMIN",
			"uid":  42,
			"iat":  now.Unix(),
			"exp":  now.Add(10 * time.Minute).Unix(),
		})
		claims, err := v.Verify(tok)
		if err != nil {
			t.Fatalf("alg %s verify failed: %v", alg.Alg(), err)
		}
		if claims.Subject != "admin" || claims.Role != "ADMIN" || claims.UserID != 42 {
			t.Fatalf("unexpected claims for %s: %+v", alg.Alg(), claims)
		}
	}

	// Expired token must fail.
	expired := signTestToken(t, testSecret, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "u", "iss": "ecommerce", "role": "USER",
		"exp": now.Add(-time.Minute).Unix(),
	})
	if _, err := v.Verify(expired); err == nil {
		t.Fatal("expected expired token to fail")
	}

	// Wrong issuer must fail.
	badIss := signTestToken(t, testSecret, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "u", "iss": "other", "role": "USER",
		"exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(badIss); err == nil {
		t.Fatal("expected wrong issuer to fail")
	}

	// alg=none must fail.
	noneTok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": "u", "iss": "ecommerce", "role": "ADMIN",
		"exp": now.Add(time.Minute).Unix(),
	})
	noneStr, _ := noneTok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if _, err := v.Verify(noneStr); err == nil {
		t.Fatal("expected alg=none to fail")
	}
}

func TestMiddlewareIgnoresForgedHeadersAndEnforcesRoles(t *testing.T) {
	gin.SetMode(gin.TestMode)
	v, _ := NewJWTVerifier(testSecret, "ecommerce")
	r := gin.New()
	r.Use(AuthParser(func() *JWTVerifier { return v }))
	r.GET("/public", func(c *gin.Context) { c.Status(http.StatusOK) })
	r.POST("/admin", RequireRole("ADMIN"), func(c *gin.Context) { c.Status(http.StatusOK) })

	// Forged X-Auth-Role without JWT -> 401.
	req := httptest.NewRequest(http.MethodPost, "/admin", nil)
	req.Header.Set("X-Auth-Role", "ADMIN")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Valid USER token -> 403.
	userTok := signTestToken(t, testSecret, jwt.SigningMethodHS384, jwt.MapClaims{
		"sub": "shopper", "iss": "ecommerce", "role": "USER",
		"exp": time.Now().Add(time.Minute).Unix(),
	})
	req = httptest.NewRequest(http.MethodPost, "/admin", nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rec.Code, rec.Body.String())
	}

	// Invalid token on public route must still pass through as anonymous.
	req = httptest.NewRequest(http.MethodGet, "/public", nil)
	req.Header.Set("Authorization", "Bearer invalid.jwt.token")
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected public route 200 even with invalid token, got %d", rec.Code)
	}
}
