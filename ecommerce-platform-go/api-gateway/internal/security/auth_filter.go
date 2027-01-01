package security

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const (
	UserHeader   = "X-Auth-User"
	UserIDHeader = "X-Auth-User-Id"
	RoleHeader   = "X-Auth-Role"

	BearerPrefix = "Bearer "

	ErrMissingToken = "A bearer token is required for this endpoint"
	ErrInvalidToken = "The bearer token is invalid or has expired"
)

var identityHeaders = []string{UserHeader, UserIDHeader, RoleHeader}

type publicRoute struct {
	method  string
	pattern string
}

// PublicRoutes is the exact 11-entry public allowlist from docs/go-port-contracts.md Section 2.3.
var publicRoutes = []publicRoute{
	{http.MethodPost, "/api/auth/register"},
	{http.MethodPost, "/api/auth/login"},
	{http.MethodGet, "/api/products"},
	{http.MethodGet, "/api/products/*"},
	{http.MethodGet, "/api/products/key/*"},
	{http.MethodPost, "/api/products/bulk"},
	{http.MethodGet, "/api/categories"},
	{http.MethodGet, "/api/inventory"},
	{http.MethodGet, "/api/inventory/*"},
	{http.MethodGet, "/api/search"},
	{http.MethodGet, "/api/search/**"},
}

// IsPublic returns true if (method, path) matches one of the 11 public routes.
func IsPublic(method, path string) bool {
	for _, pr := range publicRoutes {
		if pr.method == method && AntMatch(pr.pattern, path) {
			return true
		}
	}
	return false
}

// ErrorResponse matches the platform's standard JSON error envelope.
type ErrorResponse struct {
	Timestamp   string            `json:"timestamp"`
	Status      int               `json:"status"`
	Error       string            `json:"error"`
	Message     string            `json:"message"`
	Path        string            `json:"path"`
	FieldErrors map[string]string `json:"fieldErrors,omitempty"`
}

// WriteError writes a standard JSON ErrorResponse.
func WriteError(w http.ResponseWriter, r *http.Request, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	body := ErrorResponse{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Status:    status,
		Error:     http.StatusText(status),
		Message:   message,
		Path:      r.URL.Path,
	}
	_ = json.NewEncoder(w).Encode(body)
}

// EdgeAuthFilter strips forged X-Auth-* headers unconditionally, allows public routes,
// verifies Bearer JWTs on all other routes, and injects verified X-Auth-* headers while
// leaving Authorization untouched.
type EdgeAuthFilter struct {
	verifier atomic.Pointer[JWTVerifier]
	logger   *slog.Logger
}

func NewEdgeAuthFilter(verifier *JWTVerifier, logger *slog.Logger) *EdgeAuthFilter {
	if logger == nil {
		logger = slog.Default()
	}
	f := &EdgeAuthFilter{logger: logger}
	f.verifier.Store(verifier)
	return f
}

// SetVerifier atomically swaps the JWT verifier (used on config refresh).
func (f *EdgeAuthFilter) SetVerifier(verifier *JWTVerifier) {
	f.verifier.Store(verifier)
}

func (f *EdgeAuthFilter) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// FIRST, unconditionally, before any route or auth decision.
		forged := false
		for _, h := range identityHeaders {
			if len(r.Header.Values(h)) > 0 {
				forged = true
				r.Header.Del(h)
			}
		}
		if forged {
			remote := r.RemoteAddr
			if remote == "" {
				remote = "unknown"
			}
			f.logger.Warn("Client supplied identity headers - stripped",
				"method", r.Method,
				"path", r.URL.Path,
				"remoteAddr", remote,
			)
		}

		if IsPublic(r.Method, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		token, ok := bearerToken(r)
		if !ok {
			WriteError(w, r, http.StatusUnauthorized, ErrMissingToken)
			return
		}

		verifier := f.verifier.Load()
		claims, err := verifier.Verify(token)
		if err != nil {
			f.logger.Debug("Rejected JWT at the edge", "err", err)
			WriteError(w, r, http.StatusUnauthorized, ErrInvalidToken)
			return
		}

		r.Header.Set(UserHeader, claims.Subject)
		r.Header.Set(RoleHeader, claims.Role)
		if claims.HasUserID {
			r.Header.Set(UserIDHeader, claims.UserID)
		}
		// Authorization header is intentionally kept untouched for downstream verification.
		next.ServeHTTP(w, r)
	})
}

func bearerToken(r *http.Request) (string, bool) {
	auth := r.Header.Get("Authorization")
	if auth == "" || !strings.HasPrefix(auth, BearerPrefix) {
		return "", false
	}
	tok := strings.TrimSpace(auth[len(BearerPrefix):])
	if tok == "" {
		return "", false
	}
	return tok, true
}
