package registry

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPortJSONRoundTrip(t *testing.T) {
	t.Run("bare integer decodes and encodes as eureka object", func(t *testing.T) {
		var p Port
		if err := json.Unmarshal([]byte(`8080`), &p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if p.Value != 8080 || !p.Enabled {
			t.Fatalf("got %+v, want {Value:8080 Enabled:true}", p)
		}
		encoded, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("marshal error: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal(encoded, &out); err != nil {
			t.Fatalf("unmarshal encoded error: %v", err)
		}
		if out["$"] != float64(8080) || out["@enabled"] != "true" {
			t.Fatalf("encoded = %s, want {\"$\":8080,\"@enabled\":\"true\"}", encoded)
		}
	})

	t.Run("eureka object with string enabled decodes cleanly", func(t *testing.T) {
		var p Port
		if err := json.Unmarshal([]byte(`{"$": 8082, "@enabled": "true"}`), &p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if p.Value != 8082 || !p.Enabled {
			t.Fatalf("got %+v, want {Value:8082 Enabled:true}", p)
		}
	})

	t.Run("eureka object with false bool decodes cleanly", func(t *testing.T) {
		var p Port
		if err := json.Unmarshal([]byte(`{"$": 8083, "@enabled": false}`), &p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if p.Value != 8083 || p.Enabled {
			t.Fatalf("got %+v, want {Value:8083 Enabled:false}", p)
		}
	})
}

func TestFastLeaseEvictionAndRenewal(t *testing.T) {
	reg := New(50*time.Millisecond, 20*time.Millisecond, quietLogger())
	reg.Start()
	defer reg.Stop()

	ephemeral := reg.Register("order-service", Instance{
		HostName: "host-a",
		IPAddr:   "10.0.0.1",
		Port:     Port{Value: 8084, Enabled: true},
	})
	alive := reg.Register("catalog-service", Instance{
		HostName: "host-b",
		IPAddr:   "10.0.0.2",
		Port:     Port{Value: 8082, Enabled: true},
	})

	if ephemeral.InstanceID != "10.0.0.1:ORDER-SERVICE:8084" {
		t.Fatalf("unexpected generated instanceId: %q", ephemeral.InstanceID)
	}

	// Keep catalog-service alive by renewing every 15ms while order-service goes silent.
	stopRenew := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-ticker.C:
				reg.Renew("catalog-service", alive.InstanceID)
			}
		}
	}()

	time.Sleep(140 * time.Millisecond)
	close(stopRenew)
	wg.Wait()

	if _, ok := reg.GetApp("order-service"); ok {
		t.Fatal("expected order-service to be evicted after lease expiry")
	}
	if app, ok := reg.GetApp("catalog-service"); !ok || len(app.Application.Instance) != 1 {
		t.Fatalf("expected catalog-service to remain alive via renewals, got ok=%v app=%+v", ok, app)
	}
}

func TestConcurrentRegistryStress(t *testing.T) {
	reg := New(2*time.Second, 50*time.Millisecond, quietLogger())
	reg.Start()
	defer reg.Stop()

	const workers = 16
	const iters = 80

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			app := fmt.Sprintf("svc-%d", id%4)
			instID := fmt.Sprintf("10.0.0.%d:%s:%d", id, app, 9000+id)
			for i := range iters {
				reg.Register(app, Instance{
					InstanceID: instID,
					IPAddr:     fmt.Sprintf("10.0.0.%d", id),
					Port:       Port{Value: 9000 + id, Enabled: true},
					Status:     "UP",
					Metadata:   map[string]string{"iter": fmt.Sprintf("%d", i)},
				})
				reg.Renew(app, instID)
				_ = reg.GetApps()
				_, _ = reg.GetApp(app)
				_ = reg.SnapshotAll()
				_, _ = reg.Stats()
				if i%3 == 0 {
					reg.Deregister(app, instID)
				}
			}
			reg.Deregister(app, instID)
		}(w)
	}
	wg.Wait()

	apps, instances := reg.Stats()
	if apps != 0 || instances != 0 {
		t.Fatalf("expected empty registry after cleanup, got apps=%d instances=%d", apps, instances)
	}
}
