package security

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const (
	ErrMsgUnauthorized = "Authentication required. Send a valid Bearer token."
	ErrMsgForbidden    = "You do not have permission to perform this action."
)

// ErrorResponse matches docs/go-port-contracts.md Section 1.2.
type ErrorResponse struct {
	Timestamp   string            `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

// WriteError writes a JSON ErrorResponse envelope.
func WriteError(w http.ResponseWriter, r *http.Request, status int, message string, fieldErrors map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorResponse{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Status:      status,
		Error:       http.StatusText(status),
		Message:     message,
		Path:        r.URL.Path,
		FieldErrors: fieldErrors,
	})
}

type claimsKey struct{}

// ClaimsFromContext returns the verified JWT caller from context, if authenticated.
func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(Claims)
	return c, ok
}

// VerifierProvider returns the active JWTVerifier (supports hot reload via config Manager).
type VerifierProvider func() *JWTVerifier

// ParseJWT attaches verified caller claims to request context without rejecting.
// Missing/invalid/expired tokens leave the request anonymous.
// X-Auth-* headers are strictly ignored.
func ParseJWT(provider VerifierProvider, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
			if token != "" && provider != nil {
				if v := provider(); v != nil {
					if claims, err := v.Verify(token); err == nil {
						r = r.WithContext(context.WithValue(r.Context(), claimsKey{}, claims))
					}
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

// RequireAdmin enforces an authenticated ADMIN role, returning exact 401/403 JSON envelopes.
func RequireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := ClaimsFromContext(r.Context())
		if !ok {
			WriteError(w, r, http.StatusUnauthorized, ErrMsgUnauthorized, nil)
			return
		}
		if !strings.EqualFold(claims.Role, "ADMIN") {
			WriteError(w, r, http.StatusForbidden, ErrMsgForbidden, nil)
			return
		}
		next(w, r)
	}
}

// Authorize wraps an http.Handler and applies exact search-service route authorization:
//   - Public: GET /api/search, GET /api/search/**, GET /actuator/health,
//     GET /actuator/health/liveness, GET /actuator/health/readiness,
//     GET /actuator/prometheus, /error
//   - ADMIN-only: /actuator/** (info, env, refresh, etc.)
func Authorize(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if isPublic(r.Method, p) {
			next.ServeHTTP(w, r)
			return
		}
		if strings.HasPrefix(p, "/actuator/") || p == "/actuator" {
			claims, ok := ClaimsFromContext(r.Context())
			if !ok {
				WriteError(w, r, http.StatusUnauthorized, ErrMsgUnauthorized, nil)
				return
			}
			if !strings.EqualFold(claims.Role, "ADMIN") {
				WriteError(w, r, http.StatusForbidden, ErrMsgForbidden, nil)
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isPublic(method, path string) bool {
	if path == "/error" {
		return true
	}
	if method != http.MethodGet && method != http.MethodHead {
		return false
	}
	if path == "/api/search" || strings.HasPrefix(path, "/api/search/") {
		return true
	}
	switch path {
	case "/actuator/health",
		"/actuator/health/liveness",
		"/actuator/health/readiness",
		"/actuator/prometheus":
		return true
	default:
		return false
	}
}
