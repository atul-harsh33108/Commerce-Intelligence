package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/search-service/internal/config"
	"github.com/ecommerce/search-service/internal/es"
	"github.com/ecommerce/search-service/internal/search"
	"github.com/ecommerce/search-service/internal/security"
	"github.com/ecommerce/search-service/internal/telemetry"
	"github.com/golang-jwt/jwt/v5"
	"github.com/shopspring/decimal"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

const handlerTestSecret = "dev-only-signing-key-not-used-anywhere-else-0123456789"

type stubSearcher struct {
	searchFn  func(ctx context.Context, p search.SearchParams) (search.SearchResponse, error)
	suggestFn func(ctx context.Context, partial string, limit int) ([]string, error)
	countFn   func(ctx context.Context) (int64, error)
}

func (s *stubSearcher) Search(ctx context.Context, p search.SearchParams) (search.SearchResponse, error) {
	return s.searchFn(ctx, p)
}
func (s *stubSearcher) SuggestCategories(ctx context.Context, partial string, limit int) ([]string, error) {
	return s.suggestFn(ctx, partial, limit)
}
func (s *stubSearcher) DocumentCount(ctx context.Context) (int64, error) {
	return s.countFn(ctx)
}

type stubLoader struct {
	cfg *config.Config
}

func (l stubLoader) Load(context.Context) (*config.Config, error) {
	return l.cfg, nil
}

func makeJWT(t *testing.T, role string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS384, jwt.MapClaims{
		"sub":  "tester",
		"iss":  "ecommerce",
		"role": role,
		"uid":  1,
		"exp":  time.Now().Add(time.Hour).Unix(),
	})
	s, err := tok.SignedString([]byte(handlerTestSecret))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newTestRouter(t *testing.T, srch Searcher, hc HealthChecker) http.Handler {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.JWT.Secret = handlerTestSecret
	mgr, err := config.NewManager(cfg, stubLoader{cfg: cfg})
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := security.NewJWTVerifier(handlerTestSecret, "ecommerce")
	if err != nil {
		t.Fatal(err)
	}
	tel := telemetry.New("search-service", "", nil)
	return NewRouter(Options{
		Searcher:         srch,
		ConfigManager:    mgr,
		HealthCheck:      hc,
		Telemetry:        tel,
		VerifierProvider: func() *security.JWTVerifier { return verifier },
	})
}

func TestSearchUnavailableReturns503AndRetryAfter(t *testing.T) {
	router := newTestRouter(t, &stubSearcher{
		searchFn: func(context.Context, search.SearchParams) (search.SearchResponse, error) {
			return search.SearchResponse{}, fmt.Errorf("%w: connection refused", search.ErrUnavailable)
		},
		suggestFn: func(context.Context, string, int) ([]string, error) {
			return nil, search.ErrUnavailable
		},
		countFn: func(context.Context) (int64, error) {
			return 0, search.ErrUnavailable
		},
	}, nil)

	for _, path := range []string{"/api/search?q=beauty", "/api/search/suggest?q=b", "/api/search/status"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)

		if rr.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: status = %d, want 503", path, rr.Code)
		}
		if rr.Header().Get("Retry-After") != "5" {
			t.Errorf("%s: Retry-After = %q, want 5", path, rr.Header().Get("Retry-After"))
		}
		var er security.ErrorResponse
		if err := json.Unmarshal(rr.Body.Bytes(), &er); err != nil {
			t.Fatalf("%s: decode error: %v", path, err)
		}
		if er.Message != ErrMsgSearchUnavailable {
			t.Errorf("%s: message = %q, want %q", path, er.Message, ErrMsgSearchUnavailable)
		}
	}
}

func TestSearchParamsClampingAndJSONContract(t *testing.T) {
	price := decimal.RequireFromString("59.90")
	var captured search.SearchParams
	router := newTestRouter(t, &stubSearcher{
		searchFn: func(_ context.Context, p search.SearchParams) (search.SearchResponse, error) {
			captured = p
			return search.SearchResponse{
				Query: p.Query,
				Results: []search.SearchHit{{
					ProductKey: "k1",
					Price:      &price,
					Active:     true,
					Score:      2.0,
				}},
				Categories: []search.Facet{{Value: "health_beauty", Count: 1}},
				TotalHits:  1,
				Page:       p.Page,
				Size:       p.Size,
				TotalPages: 1,
			}, nil
		},
		suggestFn: func(_ context.Context, partial string, limit int) ([]string, error) {
			if limit != 50 {
				t.Errorf("expected limit clamped to 50, got %d", limit)
			}
			return []string{"health_beauty"}, nil
		},
		countFn: func(context.Context) (int64, error) {
			return 42, nil
		},
	}, func(context.Context) (es.HealthStatus, error) {
		return es.HealthStatus{Status: "green", ClusterName: "test"}, nil
	})

	// Missing q -> query:null, page=-2 clamped to 0, size=999 clamped to 100.
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search?page=-2&size=999", nil))
	if rr.Code != 200 {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if captured.Query != nil || captured.Page != 0 || captured.Size != 100 {
		t.Errorf("unexpected captured params: %+v", captured)
	}
	if !strings.Contains(rr.Body.String(), `"query":null`) || !strings.Contains(rr.Body.String(), `"price":59.9`) || strings.Contains(rr.Body.String(), `"price":"`) {
		t.Errorf("unexpected body: %s", rr.Body.String())
	}

	// Suggest limit clamped.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search/suggest?q=bea&limit=999", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"health_beauty"`) {
		t.Errorf("suggest failed: %d %s", rr.Code, rr.Body.String())
	}

	// Status.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/search/status", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"documents":42`) || !strings.Contains(rr.Body.String(), `"index":"products"`) {
		t.Errorf("status failed: %d %s", rr.Code, rr.Body.String())
	}
}

func TestActuatorAuthAndRedaction(t *testing.T) {
	router := newTestRouter(t, &stubSearcher{
		searchFn:  func(context.Context, search.SearchParams) (search.SearchResponse, error) { return search.SearchResponse{}, nil },
		suggestFn: func(context.Context, string, int) ([]string, error) { return []string{}, nil },
		countFn:   func(context.Context) (int64, error) { return 0, nil },
	}, func(context.Context) (es.HealthStatus, error) {
		return es.HealthStatus{Status: "yellow", ClusterName: "docker"}, nil
	})

	// Public health & prometheus.
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/actuator/health", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"status":"UP"`) {
		t.Errorf("health failed: %d %s", rr.Code, rr.Body.String())
	}

	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/actuator/prometheus", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), "http_server_requests_seconds") {
		t.Errorf("prometheus failed: %d", rr.Code)
	}

	// /actuator/info requires ADMIN.
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/actuator/info", nil))
	if rr.Code != 401 {
		t.Errorf("info anon = %d, want 401", rr.Code)
	}

	reqUser := httptest.NewRequest(http.MethodGet, "/actuator/info", nil)
	reqUser.Header.Set("Authorization", "Bearer "+makeJWT(t, "USER"))
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, reqUser)
	if rr.Code != 403 {
		t.Errorf("info USER = %d, want 403", rr.Code)
	}

	reqAdmin := httptest.NewRequest(http.MethodGet, "/actuator/info", nil)
	reqAdmin.Header.Set("Authorization", "Bearer "+makeJWT(t, "ADMIN"))
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, reqAdmin)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"search-service"`) {
		t.Errorf("info ADMIN = %d %s", rr.Code, rr.Body.String())
	}

	// /actuator/env redacts secret.
	reqEnv := httptest.NewRequest(http.MethodGet, "/actuator/env", nil)
	reqEnv.Header.Set("Authorization", "Bearer "+makeJWT(t, "ADMIN"))
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, reqEnv)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"[REDACTED]"`) || strings.Contains(rr.Body.String(), handlerTestSecret) {
		t.Errorf("env redaction failed: %d %s", rr.Code, rr.Body.String())
	}
}
