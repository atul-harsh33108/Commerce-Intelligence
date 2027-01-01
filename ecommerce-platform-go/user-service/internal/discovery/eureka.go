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
	"time"
)

const (
	DefaultRenewalInterval = 10 * time.Second
	DefaultLeaseExpiration = 30
)

// Client registers user-service with Eureka, renews its lease every 10s, and deregisters on stop.
type Client struct {
	baseURL         string
	appName         string
	instanceID      string
	hostName        string
	ipAddr          string
	port            int
	renewalInterval time.Duration
	httpClient      *http.Client
	logger          *slog.Logger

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
		appName = "USER-SERVICE"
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
		httpClient:      hc,
		logger:          logger,
	}
}

// Start attempts initial registration (warning without failing startup if unreachable)
// and launches the background heartbeat loop.
func (c *Client) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel

	if err := c.Register(ctx); err != nil {
		c.logger.Warn("eureka initial registration failed; will retry on heartbeat", "app", c.appName, "err", err)
	} else {
		c.logger.Info("registered with eureka", "app", c.appName, "instanceId", c.instanceID, "url", c.baseURL)
	}

	c.wg.Add(1)
	go c.heartbeatLoop(ctx)
}

// Stop halts the heartbeat loop and deregisters this instance (best effort).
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
				c.logger.Warn("eureka heartbeat failed; retrying registration", "app", c.appName, "err", err)
				if rErr := c.Register(ctx); rErr != nil {
					c.logger.Warn("eureka re-registration failed", "app", c.appName, "err", rErr)
				}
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

// Register sends POST /eureka/apps/{APP_NAME} with IP-preferred metadata wrapped in {"instance":{...}}.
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
