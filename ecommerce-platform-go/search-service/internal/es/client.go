package es

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
)

// NewClient creates an Elasticsearch 8 client configured with explicit connect and socket timeouts.
func NewClient(uris []string, connTimeout, socketTimeout time.Duration) (*elasticsearch.Client, error) {
	if len(uris) == 0 {
		return nil, errors.New("at least one Elasticsearch URI is required")
	}
	if connTimeout <= 0 {
		connTimeout = 2 * time.Second
	}
	if socketTimeout <= 0 {
		socketTimeout = 5 * time.Second
	}

	dialer := &net.Dialer{
		Timeout:   connTimeout,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   connTimeout,
		ResponseHeaderTimeout: socketTimeout,
	}

	return elasticsearch.NewClient(elasticsearch.Config{
		Addresses: uris,
		Transport: transport,
	})
}

// HealthStatus summarizes the Elasticsearch cluster health response.
type HealthStatus struct {
	Status      string `json:"status"`
	ClusterName string `json:"cluster_name"`
}

// ClusterHealth calls GET /_cluster/health and returns cluster status (green/yellow/red).
func ClusterHealth(ctx context.Context, client *elasticsearch.Client) (HealthStatus, error) {
	if client == nil {
		return HealthStatus{}, errors.New("elasticsearch client is nil")
	}
	res, err := client.Cluster.Health(
		client.Cluster.Health.WithContext(ctx),
	)
	if err != nil {
		return HealthStatus{}, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return HealthStatus{}, err
	}
	if res.IsError() {
		return HealthStatus{}, fmt.Errorf("elasticsearch cluster health HTTP %d: %s", res.StatusCode, string(body))
	}
	var hs HealthStatus
	if err := json.Unmarshal(body, &hs); err != nil {
		return HealthStatus{}, fmt.Errorf("decode cluster health: %w", err)
	}
	return hs, nil
}
