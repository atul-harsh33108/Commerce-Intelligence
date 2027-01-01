package security

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const testDevSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789" // 54 bytes -> HS384

func signToken(t *testing.T, method jwt.SigningMethod, secret, issuer, sub, role string, uid int64, exp time.Time) string {
	t.Helper()
	claims := jwt.MapClaims{
		"sub":  sub,
		"iss":  issuer,
		"role": role,
		"uid":  uid,
		"iat":  time.Now().Add(-time.Minute).Unix(),
		"exp":  exp.Unix(),
	}
	tok := jwt.NewWithClaims(method, claims)
	var key any = []byte(secret)
	if method == jwt.SigningMethodNone {
		key = jwt.UnsafeAllowNoneSignatureType
	}
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func TestJWTVerifierAlgorithmsAndChecks(t *testing.T) {
	v, err := NewJWTVerifier(testDevSecret, "ecommerce")
	if err != nil {
		t.Fatal(err)
	}

	future := time.Now().Add(time.Hour)
	for _, alg := range []jwt.SigningMethod{jwt.SigningMethodHS256, jwt.SigningMethodHS384, jwt.SigningMethodHS512} {
		tok := signToken(t, alg, testDevSecret, "ecommerce", "alice", "ADMIN", 42, future)
		claims, err := v.Verify(tok)
		if err != nil {
			t.Errorf("alg %s failed: %v", alg.Alg(), err)
			continue
		}
		if claims.Subject != "alice" || claims.Role != "ADMIN" || !claims.HasUserID || claims.UserID != 42 {
			t.Errorf("unexpected claims for %s: %+v", alg.Alg(), claims)
		}
	}

	// Reject alg=none.
	noneTok := signToken(t, jwt.SigningMethodNone, "", "ecommerce", "mallory", "ADMIN", 1, future)
	if _, err := v.Verify(noneTok); err == nil {
		t.Error("expected alg=none to be rejected")
	}

	// Reject wrong issuer.
	badIss := signToken(t, jwt.SigningMethodHS384, testDevSecret, "other", "alice", "ADMIN", 1, future)
	if _, err := v.Verify(badIss); err == nil {
		t.Error("expected wrong issuer to be rejected")
	}

	// Reject expired token.
	expTok := signToken(t, jwt.SigningMethodHS384, testDevSecret, "ecommerce", "alice", "ADMIN", 1, time.Now().Add(-time.Minute))
	if _, err := v.Verify(expTok); err == nil {
		t.Error("expected expired token to be rejected")
	}
}

func TestAuthorizeRoutesAndForgedHeaders(t *testing.T) {
	v, err := NewJWTVerifier(testDevSecret, "ecommerce")
	if err != nil {
		t.Fatal(err)
	}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	chain := ParseJWT(func() *JWTVerifier { return v }, Authorize(okHandler))

	userTok := signToken(t, jwt.SigningMethodHS384, testDevSecret, "ecommerce", "bob", "USER", 7, time.Now().Add(time.Hour))
	adminTok := signToken(t, jwt.SigningMethodHS384, testDevSecret, "ecommerce", "admin", "ADMIN", 1, time.Now().Add(time.Hour))

	tests := []struct {
		name       string
		method     string
		path       string
		auth       string
		forgeAdmin bool
		wantStatus int
		wantMsg    string
	}{
		{"public search", "GET", "/api/search", "", false, 200, ""},
		{"public suggest", "GET", "/api/search/suggest", "", false, 200, ""},
		{"public status", "GET", "/api/search/status", "", false, 200, ""},
		{"public health", "GET", "/actuator/health", "", false, 200, ""},
		{"public liveness", "GET", "/actuator/health/liveness", "", false, 200, ""},
		{"public readiness", "GET", "/actuator/health/readiness", "", false, 200, ""},
		{"public prometheus", "GET", "/actuator/prometheus", "", false, 200, ""},
		{"public error", "GET", "/error", "", false, 200, ""},
		{"info anon", "GET", "/actuator/info", "", false, 401, ErrMsgUnauthorized},
		{"info forged header", "GET", "/actuator/info", "", true, 401, ErrMsgUnauthorized},
		{"info user forbidden", "GET", "/actuator/info", "Bearer " + userTok, false, 403, ErrMsgForbidden},
		{"info admin ok", "GET", "/actuator/info", "Bearer " + adminTok, false, 200, ""},
		{"env user forbidden", "GET", "/actuator/env", "Bearer " + userTok, false, 403, ErrMsgForbidden},
		{"env admin ok", "GET", "/actuator/env", "Bearer " + adminTok, false, 200, ""},
		{"refresh anon", "POST", "/actuator/refresh", "", false, 401, ErrMsgUnauthorized},
		{"refresh user forbidden", "POST", "/actuator/refresh", "Bearer " + userTok, false, 403, ErrMsgForbidden},
		{"refresh admin ok", "POST", "/actuator/refresh", "Bearer " + adminTok, false, 200, ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			if tc.forgeAdmin {
				req.Header.Set("X-Auth-Role", "ADMIN")
				req.Header.Set("X-Auth-User", "admin")
				req.Header.Set("X-Auth-User-Id", "1")
			}
			rr := httptest.NewRecorder()
			chain.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if tc.wantMsg != "" {
				var er ErrorResponse
				if err := json.Unmarshal(rr.Body.Bytes(), &er); err != nil {
					t.Fatalf("decode error envelope: %v", err)
				}
				if er.Message != tc.wantMsg || er.Path != tc.path || er.Status != tc.wantStatus {
					t.Errorf("unexpected error envelope: %+v", er)
				}
			}
		})
	}
}
