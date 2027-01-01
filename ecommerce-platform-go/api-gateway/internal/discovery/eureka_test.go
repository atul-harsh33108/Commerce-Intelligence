package discovery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEurekaClient_LifecycleAndRoundRobin(t *testing.T) {
	var registered, heartbeat, deregistered atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/eureka/apps/API-GATEWAY":
			registered.Add(1)
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if _, ok := body["instance"]; !ok {
				http.Error(w, "missing instance wrapper", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/eureka/apps/API-GATEWAY/"):
			heartbeat.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/eureka/apps/API-GATEWAY/"):
			deregistered.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/eureka/apps":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"applications": {
					"application": [
						{
							"name": "CATALOG-SERVICE",
							"instance": [
								{"instanceId": "c1", "hostName": "127.0.0.1", "ipAddr": "127.0.0.1", "status": "UP", "port": {"$": 8082}},
								{"instanceId": "c2", "hostName": "127.0.0.2", "ipAddr": "127.0.0.2", "status": "UP", "port": {"$": 18082}},
								{"instanceId": "c3", "hostName": "127.0.0.3", "ipAddr": "127.0.0.3", "status": "DOWN", "port": {"$": 28082}}
							]
						}
					]
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(Options{
		EurekaURL:  srv.URL + "/eureka/",
		AppName:    "API-GATEWAY",
		Port:       8080,
		IPAddr:     "127.0.0.1",
		HTTPClient: srv.Client(),
	})

	ctx := context.Background()
	if err := client.Register(ctx); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if status, err := client.Heartbeat(ctx); err != nil || status != http.StatusOK {
		t.Fatalf("Heartbeat failed: status=%d err=%v", status, err)
	}
	if err := client.Poll(ctx); err != nil {
		t.Fatalf("Poll failed: %v", err)
	}

	seen := []string{}
	for i := 0; i < 4; i++ {
		inst, ok := client.NextInstance("catalog-service")
		if !ok {
			t.Fatal("expected UP instance")
		}
		seen = append(seen, inst.InstanceID)
	}
	if strings.Join(seen, ",") != "c1,c2,c1,c2" {
		t.Fatalf("expected round-robin across UP instances only (c1,c2,c1,c2), got %v", seen)
	}

	if err := client.Deregister(ctx); err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}
	if registered.Load() != 1 || heartbeat.Load() != 1 || deregistered.Load() != 1 {
		t.Fatalf("unexpected counts reg=%d hb=%d dereg=%d", registered.Load(), heartbeat.Load(), deregistered.Load())
	}
}
