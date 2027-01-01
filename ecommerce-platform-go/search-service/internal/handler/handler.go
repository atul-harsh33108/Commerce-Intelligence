package handler

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ecommerce/search-service/internal/config"
	"github.com/ecommerce/search-service/internal/es"
	"github.com/ecommerce/search-service/internal/search"
	"github.com/ecommerce/search-service/internal/security"
	"github.com/ecommerce/search-service/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/shopspring/decimal"
)

const ErrMsgSearchUnavailable = "Search is temporarily unavailable. Browsing is unaffected."

// Searcher abstracts search-service queries for handler unit tests.
type Searcher interface {
	Search(ctx context.Context, p search.SearchParams) (search.SearchResponse, error)
	SuggestCategories(ctx context.Context, partial string, limit int) ([]string, error)
	DocumentCount(ctx context.Context) (int64, error)
}

// HealthChecker returns Elasticsearch cluster health.
type HealthChecker func(ctx context.Context) (es.HealthStatus, error)

// Options wires the HTTP router dependencies.
type Options struct {
	Searcher         Searcher
	ConfigManager    *config.Manager
	HealthCheck      HealthChecker
	Telemetry        *telemetry.Telemetry
	VerifierProvider security.VerifierProvider
	Logger           *slog.Logger
}

// NewRouter constructs the full HTTP handler with telemetry, JWT parsing, authorization, and routes.
func NewRouter(opts Options) http.Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	h := &Handler{
		searcher:   opts.Searcher,
		cfgManager: opts.ConfigManager,
		healthFn:   opts.HealthCheck,
		logger:     logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/search", h.handleSearch)
	mux.HandleFunc("GET /api/search/suggest", h.handleSuggest)
	mux.HandleFunc("GET /api/search/status", h.handleStatus)

	mux.HandleFunc("GET /actuator/health", h.handleHealth)
	mux.HandleFunc("GET /actuator/health/liveness", h.handleLiveness)
	mux.HandleFunc("GET /actuator/health/readiness", h.handleReadiness)
	if opts.Telemetry != nil && opts.Telemetry.Registry != nil {
		mux.Handle("GET /actuator/prometheus", promhttp.HandlerFor(opts.Telemetry.Registry, promhttp.HandlerOpts{}))
	} else {
		mux.Handle("GET /actuator/prometheus", promhttp.Handler())
	}

	mux.HandleFunc("GET /actuator/info", h.handleInfo)
	mux.HandleFunc("GET /actuator/env", h.handleEnv)
	mux.HandleFunc("POST /actuator/refresh", h.handleRefresh)
	mux.HandleFunc("/error", h.handleError)

	// Catch-all for unmatched paths (including other /actuator/** routes which still go through Authorize).
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		security.WriteError(w, r, http.StatusNotFound, "Not Found", nil)
	})

	var root http.Handler = mux
	root = security.Authorize(root)
	root = security.ParseJWT(opts.VerifierProvider, root)
	if opts.Telemetry != nil {
		root = opts.Telemetry.Middleware(root)
	}
	return root
}

// Handler serves search and actuator HTTP endpoints.
type Handler struct {
	searcher   Searcher
	cfgManager *config.Manager
	healthFn   HealthChecker
	logger     *slog.Logger
}

func (h *Handler) handleSearch(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/api/search")
	qVals := r.URL.Query()

	var queryPtr *string
	if qVals.Has("q") {
		raw := qVals.Get("q")
		queryPtr = &raw
	}

	category := qVals.Get("category")

	var maxPrice *decimal.Decimal
	if rawMax := strings.TrimSpace(qVals.Get("maxPrice")); rawMax != "" {
		d, err := decimal.NewFromString(rawMax)
		if err != nil {
			security.WriteError(w, r, http.StatusBadRequest, "Invalid maxPrice parameter.", map[string]string{
				"maxPrice": "must be a valid decimal number",
			})
			return
		}
		maxPrice = &d
	}

	includeInactive := false
	if rawInc := strings.TrimSpace(qVals.Get("includeInactive")); rawInc != "" {
		b, err := strconv.ParseBool(rawInc)
		if err != nil {
			security.WriteError(w, r, http.StatusBadRequest, "Invalid includeInactive parameter.", map[string]string{
				"includeInactive": "must be true or false",
			})
			return
		}
		includeInactive = b
	}

	page := 0
	if rawPage := strings.TrimSpace(qVals.Get("page")); rawPage != "" {
		if n, err := strconv.Atoi(rawPage); err == nil {
			page = n
		}
	}
	if page < 0 {
		page = 0
	}

	size := 20
	if rawSize := strings.TrimSpace(qVals.Get("size")); rawSize != "" {
		if n, err := strconv.Atoi(rawSize); err == nil {
			size = n
		}
	}
	if size < 1 {
		size = 1
	} else if size > 100 {
		size = 100
	}

	resp, err := h.searcher.Search(r.Context(), search.SearchParams{
		Query:           queryPtr,
		Category:        category,
		MaxPrice:        maxPrice,
		IncludeInactive: includeInactive,
		Page:            page,
		Size:            size,
	})
	if err != nil {
		h.writeSearchError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleSuggest(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/api/search/suggest")
	qVals := r.URL.Query()
	partial := qVals.Get("q")

	limit := 10
	if rawLimit := strings.TrimSpace(qVals.Get("limit")); rawLimit != "" {
		if n, err := strconv.Atoi(rawLimit); err == nil {
			limit = n
		}
	}
	if limit < 1 {
		limit = 1
	} else if limit > 50 {
		limit = 50
	}

	suggestions, err := h.searcher.SuggestCategories(r.Context(), partial, limit)
	if err != nil {
		h.writeSearchError(w, r, err)
		return
	}
	if suggestions == nil {
		suggestions = []string{}
	}
	writeJSON(w, http.StatusOK, suggestions)
}

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/api/search/status")
	count, err := h.searcher.DocumentCount(r.Context())
	if err != nil {
		h.writeSearchError(w, r, err)
		return
	}
	indexName := "products"
	if h.cfgManager != nil {
		indexName = h.cfgManager.Get().Search.IndexName
	}
	writeJSON(w, http.StatusOK, search.IndexStatus{
		Documents: count,
		Index:     indexName,
	})
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/health")
	if h.healthFn == nil {
		writeJSON(w, http.StatusOK, map[string]any{"status": "UP"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	hs, err := h.healthFn(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "DOWN",
			"components": map[string]any{
				"elasticsearch": map[string]any{
					"status": "DOWN",
					"details": map[string]any{
						"error": err.Error(),
					},
				},
			},
		})
		return
	}
	status := "UP"
	code := http.StatusOK
	if strings.EqualFold(hs.Status, "red") {
		status = "DOWN"
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{
		"status": status,
		"components": map[string]any{
			"elasticsearch": map[string]any{
				"status": status,
				"details": map[string]any{
					"clusterStatus": hs.Status,
					"clusterName":   hs.ClusterName,
				},
			},
		},
	})
}

func (h *Handler) handleLiveness(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/health/liveness")
	writeJSON(w, http.StatusOK, map[string]any{"status": "UP"})
}

func (h *Handler) handleReadiness(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/health/readiness")
	if h.healthFn == nil {
		writeJSON(w, http.StatusOK, map[string]any{"status": "UP"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	hs, err := h.healthFn(ctx)
	if err != nil || strings.EqualFold(hs.Status, "red") {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "DOWN"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "UP"})
}

func (h *Handler) handleInfo(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/info")
	appName := config.AppName
	profile := config.DefaultProfile
	indexName := config.DefaultIndexName
	if h.cfgManager != nil {
		cfg := h.cfgManager.Get()
		appName = cfg.AppName
		profile = cfg.Profile
		indexName = cfg.Search.IndexName
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"app": map[string]any{
			"name":    appName,
			"profile": profile,
		},
		"index": indexName,
	})
}

func (h *Handler) handleEnv(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/env")
	if h.cfgManager == nil {
		writeJSON(w, http.StatusOK, map[string]any{})
		return
	}
	writeJSON(w, http.StatusOK, h.cfgManager.Get().SafeEnv())
}

func (h *Handler) handleRefresh(w http.ResponseWriter, r *http.Request) {
	telemetry.SetRouteLabel(r, "/actuator/refresh")
	if h.cfgManager == nil {
		security.WriteError(w, r, http.StatusInternalServerError, "Config manager not configured.", nil)
		return
	}
	next, err := h.cfgManager.Refresh(r.Context())
	if err != nil {
		security.WriteError(w, r, http.StatusBadGateway, "Failed to refresh configuration: "+err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"refreshed": true,
		"profile":   next.Profile,
	})
}

func (h *Handler) handleError(w http.ResponseWriter, r *http.Request) {
	security.WriteError(w, r, http.StatusInternalServerError, "Internal Server Error", nil)
}

func (h *Handler) writeSearchError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, search.ErrUnavailable) {
		h.logger.Error("elasticsearch unavailable", "path", r.URL.Path, "err", err)
		w.Header().Set("Retry-After", "5")
		security.WriteError(w, r, http.StatusServiceUnavailable, ErrMsgSearchUnavailable, nil)
		return
	}
	h.logger.Error("search error", "path", r.URL.Path, "err", err)
	security.WriteError(w, r, http.StatusInternalServerError, "Search request failed.", nil)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
