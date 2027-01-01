package proxy

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/discovery"
	"github.com/ecommerce/api-gateway/internal/ratelimit"
	"github.com/ecommerce/api-gateway/internal/security"
	"github.com/ecommerce/api-gateway/internal/telemetry"
)

type compiledRoute struct {
	cfg           config.RouteConfig
	pathPatterns  []string
	isLB          bool
	serviceName   string
	targetURL     *url.URL
	rateLimited   bool
	setPath       string
	rewriteRegex  *regexp.Regexp
	rewriteRepl   string
	removeRespHdr []string
	flushUnbuf    bool
	transport     *http.Transport
}

// Router matches inbound requests against ordered gateway routes and reverse-proxies them.
type Router struct {
	resolver discovery.Resolver
	limiter  ratelimit.Limiter
	logger   *slog.Logger
	state    atomic.Pointer[routerState]
}

type routerState struct {
	routes    []compiledRoute
	rawRoutes []config.RouteConfig
}

// NewRouter compiles routes from cfg and builds a Router.
func NewRouter(cfg *config.Config, resolver discovery.Resolver, limiter ratelimit.Limiter, logger *slog.Logger) (*Router, error) {
	if logger == nil {
		logger = slog.Default()
	}
	r := &Router{
		resolver: resolver,
		limiter:  limiter,
		logger:   logger,
	}
	if err := r.Update(cfg); err != nil {
		return nil, err
	}
	return r, nil
}

// Update recompiles routes atomically (used during /actuator/refresh).
func (r *Router) Update(cfg *config.Config) error {
	compiled := make([]compiledRoute, 0, len(cfg.Routes))
	rawCopy := make([]config.RouteConfig, len(cfg.Routes))
	copy(rawCopy, cfg.Routes)

	for _, rc := range cfg.Routes {
		cr, err := compileRoute(rc, cfg.HTTPClient, r.logger)
		if err != nil {
			return fmt.Errorf("compile route %q: %w", rc.ID, err)
		}
		compiled = append(compiled, cr)
	}
	r.state.Store(&routerState{
		routes:    compiled,
		rawRoutes: rawCopy,
	})
	return nil
}

// Routes returns a snapshot of the active RouteConfig entries for /actuator/gateway/routes.
func (r *Router) Routes() []config.RouteConfig {
	st := r.state.Load()
	if st == nil {
		return nil
	}
	out := make([]config.RouteConfig, len(st.rawRoutes))
	copy(out, st.rawRoutes)
	return out
}

func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	st := r.state.Load()
	var matched *compiledRoute
	for i := range st.routes {
		if st.routes[i].matches(req.URL.Path) {
			matched = &st.routes[i]
			break
		}
	}
	if matched == nil {
		telemetry.SetRouteLabel(req, "unmatched")
		security.WriteError(w, req, http.StatusNotFound, "No route matched this path")
		return
	}

	telemetry.SetRouteLabel(req, matched.cfg.ID)

	if matched.rateLimited && r.limiter != nil {
		ip := ratelimit.ClientIP(req)
		res, _ := r.limiter.Allow(req.Context(), ip)
		ratelimit.WriteHeaders(w, res)
		if !res.Allowed {
			security.WriteError(w, req, http.StatusTooManyRequests, "Too many requests. Please slow down.")
			return
		}
	}

	var target *url.URL
	if matched.isLB {
		if r.resolver == nil {
			security.WriteError(w, req, http.StatusServiceUnavailable, fmt.Sprintf("Service unavailable: %s", matched.serviceName))
			return
		}
		inst, ok := r.resolver.NextInstance(matched.serviceName)
		if !ok {
			security.WriteError(w, req, http.StatusServiceUnavailable, fmt.Sprintf("Service unavailable: %s", matched.serviceName))
			return
		}
		u, err := url.Parse(inst.BaseURL())
		if err != nil {
			security.WriteError(w, req, http.StatusBadGateway, "Invalid upstream instance address")
			return
		}
		target = u
	} else {
		target = matched.targetURL
	}

	// Pass per-request target URL via context-free local ReverseProxy? Using a lightweight clone
	// avoids mutating shared ReverseProxy fields across concurrent requests.
	rp := matched.newProxyForTarget(target, r.logger)
	rp.ServeHTTP(w, req)
}

func (cr *compiledRoute) matches(path string) bool {
	for _, pat := range cr.pathPatterns {
		if security.AntMatch(pat, path) {
			return true
		}
	}
	return false
}

func (cr *compiledRoute) newProxyForTarget(target *url.URL, logger *slog.Logger) *httputil.ReverseProxy {
	rp := &httputil.ReverseProxy{
		Transport: cr.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = target.Host
			// Preserve original query string explicitly.
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery

			// Apply path transformation filters.
			if cr.setPath != "" {
				pr.Out.URL.Path = cr.setPath
				pr.Out.URL.RawPath = ""
			} else if cr.rewriteRegex != nil {
				rewritten := applyRewrite(cr.rewriteRegex, pr.In.URL.Path, cr.rewriteRepl)
				pr.Out.URL.Path = rewritten
				pr.Out.URL.RawPath = ""
			}

			// Propagate W3C traceparent across the outbound proxy hop.
			otel.GetTextMapPropagator().Inject(pr.In.Context(), propagation.HeaderCarrier(pr.Out.Header))
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logger.Error("upstream proxy error", "route", cr.cfg.ID, "target", target.String(), "err", err)
			if errors.Is(err, contextDeadline(err)) || strings.Contains(err.Error(), "Timeout") || strings.Contains(err.Error(), "timeout") {
				security.WriteError(w, r, http.StatusGatewayTimeout, "Upstream service timed out")
				return
			}
			security.WriteError(w, r, http.StatusBadGateway, "Upstream service error")
		},
	}

	if cr.flushUnbuf {
		rp.FlushInterval = -1
	}

	if len(cr.removeRespHdr) > 0 {
		hdrs := cr.removeRespHdr
		rp.ModifyResponse = func(resp *http.Response) error {
			for _, h := range hdrs {
				resp.Header.Del(h)
			}
			return nil
		}
	}

	return rp
}

func contextDeadline(err error) error {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return err
	}
	return nil
}

func compileRoute(rc config.RouteConfig, hc config.HTTPClientConfig, logger *slog.Logger) (compiledRoute, error) {
	cr := compiledRoute{
		cfg: rc,
	}

	// Parse URI (lb://service-name or fixed http(s)://host:port).
	if strings.HasPrefix(strings.ToLower(rc.URI), "lb://") {
		cr.isLB = true
		cr.serviceName = strings.TrimSpace(rc.URI[len("lb://"):])
		if cr.serviceName == "" {
			return cr, errors.New("lb:// URI missing service name")
		}
	} else {
		u, err := url.Parse(rc.URI)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return cr, fmt.Errorf("invalid target URI %q", rc.URI)
		}
		cr.targetURL = u
	}

	// Parse Path predicates.
	for _, pred := range rc.Predicates {
		if strings.HasPrefix(pred, "Path=") {
			raw := strings.TrimPrefix(pred, "Path=")
			for _, p := range strings.Split(raw, ",") {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					cr.pathPatterns = append(cr.pathPatterns, trimmed)
				}
			}
		}
	}
	if len(cr.pathPatterns) == 0 {
		return cr, errors.New("route has no Path= predicate")
	}

	// Parse filters.
	for _, f := range rc.Filters {
		switch f.Name {
		case "RequestRateLimiter":
			cr.rateLimited = true
		case "SetPath":
			cr.setPath = f.Args["template"]
		case "RewritePath":
			reStr := normalizeJavaNamedGroups(f.Args["regexp"])
			compiled, err := regexp.Compile(reStr)
			if err != nil {
				return cr, fmt.Errorf("compile RewritePath regex %q: %w", reStr, err)
			}
			cr.rewriteRegex = compiled
			cr.rewriteRepl = normalizeReplacement(f.Args["replacement"])
		case "RemoveResponseHeader":
			hdr := strings.TrimSpace(f.Args["name"])
			if hdr != "" {
				cr.removeRespHdr = append(cr.removeRespHdr, hdr)
				if strings.EqualFold(hdr, "Content-Length") {
					cr.flushUnbuf = true
				}
			}
		}
	}

	// Timeouts (per-route metadata overrides global defaults).
	connectTO := hc.ConnectTimeout
	if connectTO <= 0 {
		connectTO = 2 * time.Second
	}
	responseTO := hc.ResponseTimeout
	if responseTO <= 0 {
		responseTO = 10 * time.Second
	}
	idleTO := hc.MaxIdleTime
	if idleTO <= 0 {
		idleTO = 5 * time.Second
	}
	if v, ok := rc.Metadata["connect-timeout"]; ok {
		if ms, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && ms > 0 {
			connectTO = time.Duration(ms) * time.Millisecond
		}
	}
	if v, ok := rc.Metadata["response-timeout"]; ok {
		if ms, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && ms > 0 {
			responseTO = time.Duration(ms) * time.Millisecond
		}
	}

	// Analytics SSE route always uses unbuffered flushing and 120s timeout minimum.
	if rc.ID == "analytics-agent" {
		cr.flushUnbuf = true
		if responseTO < 120*time.Second {
			responseTO = 120 * time.Second
		}
	}

	dialer := &net.Dialer{
		Timeout:   connectTO,
		KeepAlive: 30 * time.Second,
	}
	cr.transport = &http.Transport{
		DialContext:           dialer.DialContext,
		ResponseHeaderTimeout: responseTO,
		IdleConnTimeout:       idleTO,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   16,
		ForceAttemptHTTP2:     false,
	}

	logger.Debug("compiled gateway route",
		"id", rc.ID,
		"uri", rc.URI,
		"paths", cr.pathPatterns,
		"rateLimited", cr.rateLimited,
		"flushUnbuffered", cr.flushUnbuf,
		"responseTimeout", responseTO.String(),
	)
	return cr, nil
}

// normalizeJavaNamedGroups converts Java regex `(?<name>...)` to Go RE2 `(?P<name>...)`.
func normalizeJavaNamedGroups(expr string) string {
	var b strings.Builder
	for i := 0; i < len(expr); i++ {
		if i+2 < len(expr) && expr[i] == '(' && expr[i+1] == '?' && expr[i+2] == '<' {
			// Skip lookbehinds (?<= or (?<! if ever present
			if i+3 < len(expr) && (expr[i+3] == '=' || expr[i+3] == '!') {
				b.WriteByte(expr[i])
				continue
			}
			b.WriteString("(?P<")
			i += 2
			continue
		}
		b.WriteByte(expr[i])
	}
	return b.String()
}

// normalizeReplacement converts escaped `$\{name}` into Go regex Expand `${name}`.
func normalizeReplacement(repl string) string {
	return strings.ReplaceAll(repl, `$\{`, `${`)
}

func applyRewrite(re *regexp.Regexp, path, repl string) string {
	if !re.MatchString(path) {
		return path
	}
	return re.ReplaceAllString(path, repl)
}
