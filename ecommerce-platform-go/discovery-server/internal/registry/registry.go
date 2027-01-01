package registry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultRenewalIntervalSeconds = 10
	DefaultLeaseDurationSeconds   = 30
	DefaultEvictionInterval       = 5 * time.Second
	StatusUP                      = "UP"
)

// Port accepts both the Eureka JSON object form ({"$": 8080, "@enabled": "true"})
// and a bare integer (8080) when decoding, and always encodes as the Eureka object form.
type Port struct {
	Value   int
	Enabled bool
}

// MarshalJSON encodes Port in Eureka's canonical object representation.
func (p Port) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Value   int    `json:"$"`
		Enabled string `json:"@enabled"`
	}{
		Value:   p.Value,
		Enabled: strconv.FormatBool(p.Enabled),
	})
}

// UnmarshalJSON decodes either a bare JSON integer or an Eureka port object.
func (p *Port) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*p = Port{Enabled: true}
		return nil
	}

	// Bare integer: 8080
	if trimmed[0] != '{' {
		var v int
		if err := json.Unmarshal(trimmed, &v); err != nil {
			return fmt.Errorf("invalid port value %s: %w", string(trimmed), err)
		}
		*p = Port{Value: v, Enabled: true}
		return nil
	}

	// Eureka object: {"$": 8080, "@enabled": "true"} (also accepts string "$" and bool "@enabled").
	var obj struct {
		Value   json.RawMessage `json:"$"`
		Enabled json.RawMessage `json:"@enabled"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return fmt.Errorf("invalid port object %s: %w", string(trimmed), err)
	}

	val := 0
	if len(obj.Value) > 0 && !bytes.Equal(bytes.TrimSpace(obj.Value), []byte("null")) {
		if err := json.Unmarshal(obj.Value, &val); err != nil {
			var s string
			if errStr := json.Unmarshal(obj.Value, &s); errStr != nil {
				return fmt.Errorf("invalid port '$' field %s: %w", string(obj.Value), err)
			}
			parsed, errParse := strconv.Atoi(strings.TrimSpace(s))
			if errParse != nil {
				return fmt.Errorf("invalid port '$' string %q: %w", s, errParse)
			}
			val = parsed
		}
	}

	enabled := true
	if len(obj.Enabled) > 0 && !bytes.Equal(bytes.TrimSpace(obj.Enabled), []byte("null")) {
		var b bool
		if err := json.Unmarshal(obj.Enabled, &b); err == nil {
			enabled = b
		} else {
			var s string
			if errStr := json.Unmarshal(obj.Enabled, &s); errStr == nil {
				parsed, errParse := strconv.ParseBool(strings.TrimSpace(s))
				if errParse != nil {
					return fmt.Errorf("invalid port '@enabled' value %q: %w", s, errParse)
				}
				enabled = parsed
			} else {
				return fmt.Errorf("invalid port '@enabled' field %s", string(obj.Enabled))
			}
		}
	}

	*p = Port{Value: val, Enabled: enabled}
	return nil
}

// LeaseInfo mirrors Eureka's lease metadata for an instance.
type LeaseInfo struct {
	RenewalIntervalInSecs int   `json:"renewalIntervalInSecs"`
	DurationInSecs        int   `json:"durationInSecs"`
	LastRenewalTimestamp  int64 `json:"lastRenewalTimestamp"`
	EvictionTimestamp     int64 `json:"evictionTimestamp"`
}

// Instance represents a registered service instance in the in-memory registry.
type Instance struct {
	InstanceID           string            `json:"instanceId"`
	App                  string            `json:"app"`
	HostName             string            `json:"hostName"`
	IPAddr               string            `json:"ipAddr"`
	Status               string            `json:"status"`
	Port                 Port              `json:"port"`
	HomePageURL          string            `json:"homePageUrl"`
	HealthCheckURL       string            `json:"healthCheckUrl"`
	LeaseInfo            LeaseInfo         `json:"leaseInfo"`
	LastUpdatedTimestamp int64             `json:"lastUpdatedTimestamp"`
	RegisteredAt         time.Time         `json:"registeredAt"`
	LastHeartbeatAt      time.Time         `json:"lastHeartbeatAt"`
	Metadata             map[string]string `json:"metadata,omitempty"`

	leaseOverride time.Duration
}

func (in *Instance) clone() Instance {
	out := *in
	if in.Metadata != nil {
		out.Metadata = make(map[string]string, len(in.Metadata))
		maps.Copy(out.Metadata, in.Metadata)
	}
	return out
}

// ApplicationsResponse matches Eureka's GET /eureka/apps payload.
type ApplicationsResponse struct {
	Applications Applications `json:"applications"`
}

// Applications wraps the list of registered applications.
type Applications struct {
	VersionsDelta string        `json:"versions__delta"`
	AppsHashcode  string        `json:"apps__hashcode"`
	Application   []Application `json:"application"`
}

// ApplicationResponse matches Eureka's GET /eureka/apps/:app payload.
type ApplicationResponse struct {
	Application Application `json:"application"`
}

// Application represents one named application and its UP instances.
type Application struct {
	Name     string     `json:"name"`
	Instance []Instance `json:"instance"`
}

// Registry is a concurrency-safe in-memory Eureka-compatible service registry.
// Self-preservation is intentionally disabled for local operation.
type Registry struct {
	mu               sync.RWMutex
	apps             map[string]map[string]*Instance
	defaultLease     time.Duration
	evictionInterval time.Duration
	logger           *slog.Logger

	lifecycleMu sync.Mutex
	started     bool
	stopCh      chan struct{}
	wg          sync.WaitGroup
}

// New constructs a Registry with the given default lease duration and eviction interval.
func New(defaultLease, evictionInterval time.Duration, logger *slog.Logger) *Registry {
	if defaultLease <= 0 {
		defaultLease = DefaultLeaseDurationSeconds * time.Second
	}
	if evictionInterval <= 0 {
		evictionInterval = DefaultEvictionInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Registry{
		apps:             make(map[string]map[string]*Instance),
		defaultLease:     defaultLease,
		evictionInterval: evictionInterval,
		logger:           logger,
	}
}

// Start launches the background eviction sweeper goroutine. Safe to call once.
func (r *Registry) Start() {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	if r.started {
		return
	}
	r.started = true
	r.stopCh = make(chan struct{})
	stopCh := r.stopCh
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.evictionInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case now := <-ticker.C:
				if evicted := r.EvictExpired(now); evicted > 0 {
					r.logger.Info("evicted expired instances", "count", evicted)
				}
			}
		}
	}()
}

// Stop terminates the eviction sweeper goroutine and waits for it to exit.
func (r *Registry) Stop() {
	r.lifecycleMu.Lock()
	if !r.started {
		r.lifecycleMu.Unlock()
		return
	}
	stopCh := r.stopCh
	r.started = false
	close(stopCh)
	r.lifecycleMu.Unlock()
	r.wg.Wait()
}

// Register adds or replaces an instance under the normalized uppercase app name.
func (r *Registry) Register(appName string, inst Instance) Instance {
	now := time.Now().UTC()
	nowMs := now.UnixMilli()

	normalizedApp := strings.ToUpper(strings.TrimSpace(appName))
	if normalizedApp == "" {
		normalizedApp = strings.ToUpper(strings.TrimSpace(inst.App))
	}
	inst.App = normalizedApp

	if strings.TrimSpace(inst.Status) == "" {
		inst.Status = StatusUP
	} else {
		inst.Status = strings.ToUpper(strings.TrimSpace(inst.Status))
	}

	if strings.TrimSpace(inst.InstanceID) == "" {
		host := strings.TrimSpace(inst.IPAddr)
		if host == "" {
			host = strings.TrimSpace(inst.HostName)
		}
		inst.InstanceID = fmt.Sprintf("%s:%s:%d", host, inst.App, inst.Port.Value)
	}

	if inst.LeaseInfo.RenewalIntervalInSecs <= 0 {
		inst.LeaseInfo.RenewalIntervalInSecs = DefaultRenewalIntervalSeconds
	}
	if inst.LeaseInfo.DurationInSecs <= 0 {
		inst.leaseOverride = r.defaultLease
		secs := int(math.Ceil(r.defaultLease.Seconds()))
		if secs <= 0 {
			secs = DefaultLeaseDurationSeconds
		}
		inst.LeaseInfo.DurationInSecs = secs
	} else {
		inst.leaseOverride = 0
	}
	inst.LeaseInfo.LastRenewalTimestamp = nowMs
	inst.LeaseInfo.EvictionTimestamp = 0
	inst.LastUpdatedTimestamp = nowMs
	inst.RegisteredAt = now
	inst.LastHeartbeatAt = now

	stored := inst.clone()

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.apps[stored.App] == nil {
		r.apps[stored.App] = make(map[string]*Instance)
	}
	r.apps[stored.App][stored.InstanceID] = &stored
	r.logger.Info("instance registered",
		"app", stored.App,
		"instanceId", stored.InstanceID,
		"ipAddr", stored.IPAddr,
		"port", stored.Port.Value,
		"status", stored.Status,
	)
	return stored.clone()
}

// Renew updates the heartbeat timestamp for an existing instance.
// Returns false if the application or instance ID is unknown.
func (r *Registry) Renew(appName, instanceID string) bool {
	app := strings.ToUpper(strings.TrimSpace(appName))
	now := time.Now().UTC()
	nowMs := now.UnixMilli()

	r.mu.Lock()
	defer r.mu.Unlock()

	instances, ok := r.apps[app]
	if !ok {
		return false
	}
	inst, ok := instances[instanceID]
	if !ok {
		return false
	}
	inst.LastHeartbeatAt = now
	inst.LeaseInfo.LastRenewalTimestamp = nowMs
	inst.LeaseInfo.EvictionTimestamp = 0
	inst.LastUpdatedTimestamp = nowMs
	return true
}

// Deregister removes an instance from the registry.
// Returns false if the application or instance ID is unknown.
func (r *Registry) Deregister(appName, instanceID string) bool {
	app := strings.ToUpper(strings.TrimSpace(appName))

	r.mu.Lock()
	defer r.mu.Unlock()

	instances, ok := r.apps[app]
	if !ok {
		return false
	}
	if _, exists := instances[instanceID]; !exists {
		return false
	}
	delete(instances, instanceID)
	if len(instances) == 0 {
		delete(r.apps, app)
	}
	r.logger.Info("instance deregistered", "app", app, "instanceId", instanceID)
	return true
}

// GetApps returns all applications with at least one UP instance, sorted deterministically.
func (r *Registry) GetApps() ApplicationsResponse {
	r.mu.RLock()
	defer r.mu.RUnlock()

	appNames := make([]string, 0, len(r.apps))
	for name := range r.apps {
		appNames = append(appNames, name)
	}
	sort.Strings(appNames)

	apps := make([]Application, 0, len(appNames))
	for _, name := range appNames {
		up := collectInstances(r.apps[name], true)
		if len(up) == 0 {
			continue
		}
		apps = append(apps, Application{
			Name:     name,
			Instance: up,
		})
	}

	return ApplicationsResponse{
		Applications: Applications{
			VersionsDelta: "1",
			AppsHashcode:  "",
			Application:   apps,
		},
	}
}

// GetApp returns a single application containing only its UP instances.
// Returns false if the application does not exist or has no UP instances.
func (r *Registry) GetApp(appName string) (ApplicationResponse, bool) {
	app := strings.ToUpper(strings.TrimSpace(appName))

	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.apps[app]
	if !ok {
		return ApplicationResponse{}, false
	}
	up := collectInstances(instances, true)
	if len(up) == 0 {
		return ApplicationResponse{}, false
	}
	return ApplicationResponse{
		Application: Application{
			Name:     app,
			Instance: up,
		},
	}, true
}

// SnapshotAll returns every registered application and all of its instances (including non-UP),
// sorted deterministically by app name and instance ID. Used by the HTML status page.
func (r *Registry) SnapshotAll() []Application {
	r.mu.RLock()
	defer r.mu.RUnlock()

	appNames := make([]string, 0, len(r.apps))
	for name := range r.apps {
		appNames = append(appNames, name)
	}
	sort.Strings(appNames)

	out := make([]Application, 0, len(appNames))
	for _, name := range appNames {
		all := collectInstances(r.apps[name], false)
		if len(all) == 0 {
			continue
		}
		out = append(out, Application{
			Name:     name,
			Instance: all,
		})
	}
	return out
}

// Stats returns the current count of registered applications and total instances.
func (r *Registry) Stats() (appCount, instanceCount int) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	appCount = len(r.apps)
	for _, instances := range r.apps {
		instanceCount += len(instances)
	}
	return appCount, instanceCount
}

// InstanceCount returns the live total count of registered instances.
func (r *Registry) InstanceCount() int {
	_, count := r.Stats()
	return count
}

// EvictExpired removes all instances whose elapsed time since LastHeartbeatAt
// strictly exceeds their lease duration. Returns the number of evicted instances.
func (r *Registry) EvictExpired(now time.Time) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	evicted := 0
	for appName, instances := range r.apps {
		for id, inst := range instances {
			lease := r.instanceLease(inst)
			if now.Sub(inst.LastHeartbeatAt) > lease {
				delete(instances, id)
				evicted++
				r.logger.Info("instance evicted",
					"app", appName,
					"instanceId", id,
					"lastHeartbeatAge", now.Sub(inst.LastHeartbeatAt).String(),
					"leaseDuration", lease.String(),
				)
			}
		}
		if len(instances) == 0 {
			delete(r.apps, appName)
		}
	}
	return evicted
}

func (r *Registry) instanceLease(inst *Instance) time.Duration {
	if inst.leaseOverride > 0 {
		return inst.leaseOverride
	}
	if inst.LeaseInfo.DurationInSecs > 0 {
		return time.Duration(inst.LeaseInfo.DurationInSecs) * time.Second
	}
	return r.defaultLease
}

func collectInstances(instances map[string]*Instance, upOnly bool) []Instance {
	ids := make([]string, 0, len(instances))
	for id, inst := range instances {
		if upOnly && inst.Status != StatusUP {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)

	result := make([]Instance, 0, len(ids))
	for _, id := range ids {
		result = append(result, instances[id].clone())
	}
	return result
}
