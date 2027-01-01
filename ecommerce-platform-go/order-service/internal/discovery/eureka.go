package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultRenewalInterval = 10 * time.Second
	DefaultPollInterval    = 10 * time.Second
	DefaultLeaseExpiration = 30
)

// Instance represents a discovered service instance.
type Instance struct {
	App        string
	InstanceID string
	HostName   string
	IPAddr     string
	Port       int
	Status     string
}

// BaseURL returns the HTTP origin for this instance.
func (i Instance) BaseURL() string {
	host := i.IPAddr
	if host == "" {
		host = i.HostName
	}
	return fmt.Sprintf("http://%s:%d", host, i.Port)
}

// Resolver selects the next healthy instance of a service (round-robin).
type Resolver interface {
	NextInstance(serviceName string) (Instance, bool)
}

// Client registers ORDER-SERVICE with Eureka, sends heartbeats, and caches the instance table.
type Client struct {
	baseURL         string
	appName         string
	instanceID      string
	hostName        string
	ipAddr          string
	port            int
	renewalInterval time.Duration
	pollInterval    time.Duration
	httpClient      *http.Client
	logger          *slog.Logger

	mu       sync.RWMutex
	cache    map[string][]Instance
	counters map[string]*atomic.Uint64

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Options configures a Eureka discovery Client.
type Options struct {
	EurekaURL       string
	AppName         string
	Port            int
	IPAddr          string
	HostName        string
	RenewalInterval time.Duration
	PollInterval    time.Duration
	HTTPClient      *http.Client
	Logger          *slog.Logger
}

func NewClient(opts Options) *Client {
	base := strings.TrimRight(opts.EurekaURL, "/")
	if base == "" {
		base = "http://localhost:8761/eureka"
	}
	appName := strings.ToUpper(strings.TrimSpace(opts.AppName))
	if appName == "" {
		appName = "ORDER-SERVICE"
	}
	ip := opts.IPAddr
	if ip == "" {
		ip = detectLocalIP()
	}
	host := opts.HostName
	if host == "" {
		host = ip
	}
	renewal := opts.RenewalInterval
	if renewal <= 0 {
		renewal = DefaultRenewalInterval
	}
	poll := opts.PollInterval
	if poll <= 0 {
		poll = DefaultPollInterval
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 3 * time.Second}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	instanceID := fmt.Sprintf("%s:%s:%d", ip, strings.ToLower(appName), opts.Port)
	return &Client{
		baseURL:         base,
		appName:         appName,
		instanceID:      instanceID,
		hostName:        host,
		ipAddr:          ip,
		port:            opts.Port,
		renewalInterval: renewal,
		pollInterval:    poll,
		httpClient:      hc,
		logger:          logger,
		cache:           make(map[string][]Instance),
		counters:        make(map[string]*atomic.Uint64),
	}
}

// Start attempts initial registration and poll (logging WARN on failure without aborting startup)
// and launches background heartbeat and polling goroutines.
func (c *Client) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel

	if err := c.Register(ctx); err != nil {
		c.logger.Warn("eureka initial registration failed; will retry", "app", c.appName, "err", err)
	}
	if err := c.Poll(ctx); err != nil {
		c.logger.Warn("eureka initial registry poll failed; will retry", "err", err)
	}

	c.wg.Add(2)
	go c.heartbeatLoop(ctx)
	go c.pollLoop(ctx)
}

// Stop halts background loops and deregisters this instance (best effort).
func (c *Client) Stop(ctx context.Context) {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()

	deregCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := c.Deregister(deregCtx); err != nil {
		c.logger.Warn("eureka deregister failed", "app", c.appName, "instanceId", c.instanceID, "err", err)
	}
}

func (c *Client) heartbeatLoop(ctx context.Context) {
	defer c.wg.Done()
	t := time.NewTicker(c.renewalInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			status, err := c.Heartbeat(ctx)
			if err != nil {
				c.logger.Warn("eureka heartbeat failed", "app", c.appName, "err", err)
				continue
			}
			if status == http.StatusNotFound {
				c.logger.Warn("eureka returned 404 on heartbeat; re-registering", "app", c.appName)
				if rErr := c.Register(ctx); rErr != nil {
					c.logger.Warn("eureka re-registration failed", "app", c.appName, "err", rErr)
				}
			}
		}
	}
}

func (c *Client) pollLoop(ctx context.Context) {
	defer c.wg.Done()
	t := time.NewTicker(c.pollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.Poll(ctx); err != nil {
				c.logger.Warn("eureka registry poll failed", "err", err)
			}
		}
	}
}

// Register sends POST /eureka/apps/{APP_NAME}.
func (c *Client) Register(ctx context.Context) error {
	payload := map[string]any{
		"instance": map[string]any{
			"instanceId": c.instanceID,
			"hostName":   c.ipAddr,
			"app":        c.appName,
			"ipAddr":     c.ipAddr,
			"status":     "UP",
			"port": map[string]any{
				"$":        c.port,
				"@enabled": "true",
			},
			"securePort": map[string]any{
				"$":        443,
				"@enabled": "false",
			},
			"healthCheckUrl": fmt.Sprintf("http://%s:%d/actuator/health", c.ipAddr, c.port),
			"statusPageUrl":  fmt.Sprintf("http://%s:%d/actuator/info", c.ipAddr, c.port),
			"homePageUrl":    fmt.Sprintf("http://%s:%d/", c.ipAddr, c.port),
			"dataCenterInfo": map[string]any{
				"@class": "com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo",
				"name":   "MyOwn",
			},
			"leaseInfo": map[string]any{
				"renewalIntervalInSecs": int(c.renewalInterval.Seconds()),
				"durationInSecs":        DefaultLeaseExpiration,
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("%s/apps/%s", c.baseURL, c.appName)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("eureka register HTTP %d", resp.StatusCode)
	}
	return nil
}

// Heartbeat sends PUT /eureka/apps/{APP_NAME}/{instanceID}.
func (c *Client) Heartbeat(ctx context.Context) (int, error) {
	url := fmt.Sprintf("%s/apps/%s/%s", c.baseURL, c.appName, c.instanceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// Deregister sends DELETE /eureka/apps/{APP_NAME}/{instanceID}.
func (c *Client) Deregister(ctx context.Context) error {
	url := fmt.Sprintf("%s/apps/%s/%s", c.baseURL, c.appName, c.instanceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 400 && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("eureka deregister HTTP %d", resp.StatusCode)
	}
	return nil
}

// Poll fetches GET /eureka/apps and updates the in-memory instance cache.
func (c *Client) Poll(ctx context.Context) error {
	url := fmt.Sprintf("%s/apps", c.baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("eureka poll HTTP %d", resp.StatusCode)
	}
	parsed, err := parseAppsJSON(body)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.cache = parsed
	for svc := range parsed {
		if _, ok := c.counters[svc]; !ok {
			c.counters[svc] = &atomic.Uint64{}
		}
	}
	c.mu.Unlock()
	return nil
}

// SetInstances replaces cached instances for a service (useful in tests).
func (c *Client) SetInstances(serviceName string, instances []Instance) {
	key := strings.ToUpper(serviceName)
	cp := make([]Instance, len(instances))
	copy(cp, instances)
	c.mu.Lock()
	c.cache[key] = cp
	if _, ok := c.counters[key]; !ok {
		c.counters[key] = &atomic.Uint64{}
	}
	c.mu.Unlock()
}

// NextInstance picks the next UP instance for serviceName using a per-service atomic round-robin counter.
func (c *Client) NextInstance(serviceName string) (Instance, bool) {
	key := strings.ToUpper(serviceName)
	c.mu.RLock()
	list := c.cache[key]
	counter := c.counters[key]
	c.mu.RUnlock()

	if len(list) == 0 {
		return Instance{}, false
	}
	up := make([]Instance, 0, len(list))
	for _, inst := range list {
		if inst.Status == "" || strings.EqualFold(inst.Status, "UP") {
			up = append(up, inst)
		}
	}
	if len(up) == 0 {
		return Instance{}, false
	}
	var idx uint64
	if counter != nil {
		idx = counter.Add(1) - 1
	}
	return up[idx%uint64(len(up))], true
}

func parseAppsJSON(body []byte) (map[string][]Instance, error) {
	var root struct {
		Applications struct {
			Application json.RawMessage `json:"application"`
		} `json:"applications"`
	}
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, fmt.Errorf("decode eureka apps: %w", err)
	}
	result := make(map[string][]Instance)
	rawApps := bytes.TrimSpace(root.Applications.Application)
	if len(rawApps) == 0 || bytes.Equal(rawApps, []byte("null")) {
		return result, nil
	}

	type rawApp struct {
		Name     string          `json:"name"`
		Instance json.RawMessage `json:"instance"`
	}
	var apps []rawApp
	if rawApps[0] == '[' {
		if err := json.Unmarshal(rawApps, &apps); err != nil {
			return nil, fmt.Errorf("decode eureka application array: %w", err)
		}
	} else {
		var single rawApp
		if err := json.Unmarshal(rawApps, &single); err != nil {
			return nil, fmt.Errorf("decode eureka application object: %w", err)
		}
		apps = []rawApp{single}
	}

	for _, app := range apps {
		key := strings.ToUpper(app.Name)
		rawInst := bytes.TrimSpace(app.Instance)
		if len(rawInst) == 0 || bytes.Equal(rawInst, []byte("null")) {
			continue
		}
		type eurekaInst struct {
			InstanceID string          `json:"instanceId"`
			HostName   string          `json:"hostName"`
			IPAddr     string          `json:"ipAddr"`
			Status     string          `json:"status"`
			Port       json.RawMessage `json:"port"`
		}
		var rawList []eurekaInst
		if rawInst[0] == '[' {
			if err := json.Unmarshal(rawInst, &rawList); err != nil {
				continue
			}
		} else {
			var single eurekaInst
			if err := json.Unmarshal(rawInst, &single); err != nil {
				continue
			}
			rawList = []eurekaInst{single}
		}
		for _, ri := range rawList {
			port := parseEurekaPort(ri.Port)
			if port <= 0 {
				continue
			}
			result[key] = append(result[key], Instance{
				App:        key,
				InstanceID: ri.InstanceID,
				HostName:   ri.HostName,
				IPAddr:     ri.IPAddr,
				Port:       port,
				Status:     ri.Status,
			})
		}
	}
	return result, nil
}

func parseEurekaPort(raw json.RawMessage) int {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return 0
	}
	var num int
	if err := json.Unmarshal(raw, &num); err == nil {
		return num
	}
	var obj struct {
		Value any `json:"$"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil {
		switch v := obj.Value.(type) {
		case float64:
			return int(v)
		case string:
			var p int
			_, _ = fmt.Sscanf(v, "%d", &p)
			return p
		}
	}
	return 0
}

func detectLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "127.0.0.1"
	}
	for _, a := range addrs {
		if ipnet, ok := a.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if v4 := ipnet.IP.To4(); v4 != nil {
				return v4.String()
			}
		}
	}
	return "127.0.0.1"
}
