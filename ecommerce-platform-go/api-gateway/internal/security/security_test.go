package security

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ecommerce/api-gateway/internal/config"
)

const devSecret54 = "dev-only-signing-key-not-used-anywhere-else-0123456789"

func signHMAC(t *testing.T, method jwt.SigningMethod, secret string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	s, err := tok.SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func TestAntMatch(t *testing.T) {
	cases := []struct {
		pattern string
		path    string
		want    bool
	}{
		{"/api/products/*", "/api/products/1", true},
		{"/api/products/*", "/api/products/key/abc", false},
		{"/api/products/*", "/api/products", false},
		{"/api/products/key/*", "/api/products/key/abc", true},
		{"/api/products/key/*", "/api/products/key/a/b", false},
		{"/api/search/**", "/api/search", true},
		{"/api/search/**", "/api/search/suggest", true},
		{"/api/search/**", "/api/search/a/b", true},
		{"/api/analytics/**", "/api/analytics/query", true},
		{"/api/analytics/**", "/api/analytics/schema/orders", true},
		{"/api/auth/login", "/api/auth/login", true},
		{"/api/auth/login", "/api/auth/logout", false},
	}
	for _, tc := range cases {
		if got := AntMatch(tc.pattern, tc.path); got != tc.want {
			t.Errorf("AntMatch(%q, %q) = %v, want %v", tc.pattern, tc.path, got, tc.want)
		}
	}
}

func TestEdgeAuthFilter_PublicAndProtectedRoutes(t *testing.T) {
	v, err := NewJWTVerifier(devSecret54, "ecommerce")
	if err != nil {
		t.Fatal(err)
	}
	filter := NewEdgeAuthFilter(v, nil)

	var seenHeaders http.Header
	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	})
	handler := filter.Wrap(downstream)

	publicCases := []struct{ method, path string }{
		{http.MethodPost, "/api/auth/register"},
		{http.MethodPost, "/api/auth/login"},
		{http.MethodGet, "/api/products"},
		{http.MethodGet, "/api/products/123"},
		{http.MethodGet, "/api/products/key/sku-1"},
		{http.MethodPost, "/api/products/bulk"},
		{http.MethodGet, "/api/categories"},
		{http.MethodGet, "/api/inventory"},
		{http.MethodGet, "/api/inventory/sku-1"},
		{http.MethodGet, "/api/search"},
		{http.MethodGet, "/api/search/suggest"},
		{http.MethodGet, "/api/search/a/b"},
	}
	for _, tc := range publicCases {
		seenHeaders = nil
		req := httptest.NewRequest(tc.method, tc.path, nil)
		// Attempt to forge identity headers on public routes.
		req.Header.Set("X-Auth-Role", "ADMIN")
		req.Header.Set("X-Auth-User", "evil")
		req.Header.Set("X-Auth-User-Id", "999")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("public %s %s: got %d, want 200", tc.method, tc.path, rec.Code)
		}
		if seenHeaders.Get("X-Auth-Role") != "" || seenHeaders.Get("X-Auth-User") != "" || seenHeaders.Get("X-Auth-User-Id") != "" {
			t.Errorf("public %s %s: forged headers not stripped: %+v", tc.method, tc.path, seenHeaders)
		}
	}

	protectedCases := []struct{ method, path string }{
		{http.MethodGet, "/api/analytics/health"},
		{http.MethodPost, "/api/analytics/query"},
		{http.MethodGet, "/api/orders"},
		{http.MethodGet, "/api/users/me"},
		{http.MethodPost, "/api/products"},
		{http.MethodGet, "/actuator/env"},
	}
	for _, tc := range protectedCases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("X-Auth-Role", "ADMIN")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("protected %s %s: got %d, want 401", tc.method, tc.path, rec.Code)
		}
		var er ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
			t.Fatalf("invalid error JSON: %v", err)
		}
		if er.Message != ErrMissingToken {
			t.Errorf("protected %s %s: got message %q, want %q", tc.method, tc.path, er.Message, ErrMissingToken)
		}
	}
}

func TestJWTVerifier_AlgorithmsAndValidation(t *testing.T) {
	now := time.Now()
	validClaims := func() jwt.MapClaims {
		return jwt.MapClaims{
			"sub":  "alice",
			"role": "ADMIN",
			"uid":  int64(42),
			"iss":  "ecommerce",
			"iat":  now.Unix(),
			"exp":  now.Add(time.Hour).Unix(),
		}
	}

	tests := []struct {
		name   string
		secret string
		method jwt.SigningMethod
		claims jwt.MapClaims
		wantOK bool
	}{
		{"HS256 32-byte key", "01234567890123456789012345678901", jwt.SigningMethodHS256, validClaims(), true},
		{"HS384 54-byte dev secret", devSecret54, jwt.SigningMethodHS384, validClaims(), true},
		{"HS512 64-byte key", "0123456789012345678901234567890101234567890123456789012345678901", jwt.SigningMethodHS512, validClaims(), true},
		{"wrong issuer", devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{"sub": "a", "iss": "other", "exp": now.Add(time.Hour).Unix()}, false},
		{"expired token", devSecret54, jwt.SigningMethodHS384, jwt.MapClaims{"sub": "a", "iss": "ecommerce", "exp": now.Add(-time.Minute).Unix()}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, err := NewJWTVerifier(tc.secret, "ecommerce")
			if err != nil {
				t.Fatal(err)
			}
			tok := signHMAC(t, tc.method, tc.secret, tc.claims)
			got, err := v.Verify(tok)
			if tc.wantOK && err != nil {
				t.Fatalf("expected valid, got err: %v", err)
			}
			if !tc.wantOK && err == nil {
				t.Fatalf("expected error, got valid claims: %+v", got)
			}
			if tc.wantOK && (got.Subject != "alice" || got.Role != "ADMIN" || got.UserID != "42") {
				t.Fatalf("unexpected claims: %+v", got)
			}
		})
	}

	// alg=none must be rejected.
	t.Run("alg none rejected", func(t *testing.T) {
		v, _ := NewJWTVerifier(devSecret54, "ecommerce")
		tok := jwt.NewWithClaims(jwt.SigningMethodNone, validClaims())
		signed, err := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Verify(signed); err == nil {
			t.Fatal("expected alg=none to be rejected")
		}
	})

	// Authorization header preserved downstream alongside injected X-Auth-* headers.
	t.Run("preserves Authorization header and injects identity headers", func(t *testing.T) {
		v, _ := NewJWTVerifier(devSecret54, "ecommerce")
		filter := NewEdgeAuthFilter(v, nil)
		tok := signHMAC(t, jwt.SigningMethodHS384, devSecret54, validClaims())

		var got http.Header
		handler := filter.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("X-Auth-Role", "FORGED")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
		}
		if got.Get("Authorization") != "Bearer "+tok {
			t.Fatalf("Authorization header not preserved: %q", got.Get("Authorization"))
		}
		if got.Get("X-Auth-User") != "alice" || got.Get("X-Auth-Role") != "ADMIN" || got.Get("X-Auth-User-Id") != "42" {
			t.Fatalf("unexpected injected headers: %v", got)
		}
	})
}

func TestCORSMiddleware_PreflightAndOriginEnforcement(t *testing.T) {
	corsCfg := config.DefaultConfig().CORS
	mw := CORSMiddleware(func() config.CORSConfig { return corsCfg })

	reached := false
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		w.WriteHeader(http.StatusOK)
	}))

	// Allowed origin preflight succeeds without calling downstream (auth).
	req := httptest.NewRequest(http.MethodOptions, "/api/orders", nil)
	req.Header.Set("Origin", "http://localhost:5173")
	req.Header.Set("Access-Control-Request-Method", "POST")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed preflight: got %d, want 200", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("missing/wrong ACAO header: %q", rec.Header().Get("Access-Control-Allow-Origin"))
	}
	if rec.Header().Get("Access-Control-Allow-Credentials") != "" {
		t.Fatalf("allow-credentials should be false/omitted")
	}
	if reached {
		t.Fatal("preflight should not reach downstream auth handler")
	}

	// Disallowed origin preflight gets 403 and no ACAO header.
	req2 := httptest.NewRequest(http.MethodOptions, "/api/orders", nil)
	req2.Header.Set("Origin", "https://evil.example")
	req2.Header.Set("Access-Control-Request-Method", "POST")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("disallowed preflight: got %d, want 403", rec2.Code)
	}
	if rec2.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed origin must not receive ACAO header")
	}
}
