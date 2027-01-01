package configstore

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestStripFilePrefix(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty defaults", in: "", want: DefaultConfigRepo},
		{name: "whitespace defaults", in: "   ", want: DefaultConfigRepo},
		{name: "file single slash abs", in: "file:/config-repo", want: "/config-repo"},
		{name: "file relative", in: "file:../config-repo", want: "../config-repo"},
		{name: "file triple slash abs", in: "file:///config-repo", want: "/config-repo"},
		{name: "file double slash relative", in: "file://../config-repo", want: "../config-repo"},
		{name: "bare absolute", in: "/config-repo", want: "/config-repo"},
		{name: "bare relative", in: "../config-repo", want: "../config-repo"},
		{name: "trimmed", in: "  file:/etc/config  ", want: "/etc/config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := StripFilePrefix(tc.in); got != tc.want {
				t.Fatalf("StripFilePrefix(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestPrecedenceApplicationDevBeatsServiceBase(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "application.yml", `
shared:
  key: from-application
app:
  jwt:
    issuer: ecommerce
    secret: from-application
`)
	writeFile(t, dir, "order-service.yml", `
shared:
  key: from-order-service
server:
  port: 8084
app:
  jwt:
    secret: from-order-service
`)
	writeFile(t, dir, "application-dev.yml", `
shared:
  key: from-application-dev
app:
  jwt:
    secret: from-application-dev
`)
	writeFile(t, dir, "order-service-dev.yml", `
only:
  dev-order: true
`)

	store := New(dir)
	resp, err := store.Resolve("order-service", []string{"dev"}, "")
	if err != nil {
		t.Fatalf("Resolve error: %v", err)
	}

	if resp.Label != "main" {
		t.Fatalf("label = %q, want %q", resp.Label, "main")
	}

	// Verify exact highest-to-lowest order in propertySources.
	wantOrder := []string{
		filepath.Join(dir, "order-service-dev.yml"),
		filepath.Join(dir, "application-dev.yml"),
		filepath.Join(dir, "order-service.yml"),
		filepath.Join(dir, "application.yml"),
	}
	if len(resp.PropertySources) != len(wantOrder) {
		t.Fatalf("got %d propertySources, want %d", len(resp.PropertySources), len(wantOrder))
	}
	for i, want := range wantOrder {
		if resp.PropertySources[i].Name != want {
			t.Fatalf("propertySources[%d].Name = %q, want %q", i, resp.PropertySources[i].Name, want)
		}
	}

	// application-dev.yml MUST beat order-service.yml.
	appMap := resp.Merged["app"].(map[string]any)
	jwtMap := appMap["jwt"].(map[string]any)
	if got := jwtMap["secret"]; got != "from-application-dev" {
		t.Fatalf("app.jwt.secret = %v, want from-application-dev", got)
	}
	if got := jwtMap["issuer"]; got != "ecommerce" {
		t.Fatalf("app.jwt.issuer = %v, want ecommerce", got)
	}
	shared := resp.Merged["shared"].(map[string]any)
	if got := shared["key"]; got != "from-application-dev" {
		t.Fatalf("shared.key = %v, want from-application-dev", got)
	}
	// order-service.yml unique keys still present.
	srv := resp.Merged["server"].(map[string]any)
	if got := srv["port"]; got != 8084 {
		t.Fatalf("server.port = %v, want 8084", got)
	}
}

func TestMultiProfileOrdering(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "application.yml", "k: app\n")
	writeFile(t, dir, "order-service.yml", "k: svc\n")
	writeFile(t, dir, "application-a.yml", "k: app-a\nprofileOnly: app-a\n")
	writeFile(t, dir, "application-b.yml", "k: app-b\nprofileOnly: app-b\n")
	writeFile(t, dir, "order-service-a.yml", "k: svc-a\n")
	writeFile(t, dir, "order-service-b.yml", "k: svc-b\n")

	store := New(dir)
	profiles := ParseProfiles("a, b, , ")
	if !reflect.DeepEqual(profiles, []string{"a", "b"}) {
		t.Fatalf("ParseProfiles = %v, want [a b]", profiles)
	}

	resp, err := store.Resolve("order-service", profiles, "release")
	if err != nil {
		t.Fatalf("Resolve error: %v", err)
	}
	if resp.Label != "release" {
		t.Fatalf("label = %q, want release", resp.Label)
	}

	wantOrder := []string{
		filepath.Join(dir, "order-service-b.yml"),
		filepath.Join(dir, "order-service-a.yml"),
		filepath.Join(dir, "application-b.yml"),
		filepath.Join(dir, "application-a.yml"),
		filepath.Join(dir, "order-service.yml"),
		filepath.Join(dir, "application.yml"),
	}
	if len(resp.PropertySources) != len(wantOrder) {
		t.Fatalf("got %d propertySources, want %d", len(resp.PropertySources), len(wantOrder))
	}
	for i, want := range wantOrder {
		if resp.PropertySources[i].Name != want {
			t.Fatalf("propertySources[%d] = %q, want %q", i, resp.PropertySources[i].Name, want)
		}
	}
	if got := resp.Merged["k"]; got != "svc-b" {
		t.Fatalf("merged.k = %v, want svc-b", got)
	}
	if got := resp.Merged["profileOnly"]; got != "app-b" {
		t.Fatalf("merged.profileOnly = %v, want app-b", got)
	}
}

func TestParseProfilesDefault(t *testing.T) {
	if got := ParseProfiles(" , , "); !reflect.DeepEqual(got, []string{"dev"}) {
		t.Fatalf("ParseProfiles = %v, want [dev]", got)
	}
}

func TestLiveReload(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "catalog-service.yml", "app:\n  cache-ttl: PT10M\n")

	store := New(dir)
	first, err := store.Resolve("catalog-service", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("first Resolve error: %v", err)
	}
	if got := first.Merged["app"].(map[string]any)["cache-ttl"]; got != "PT10M" {
		t.Fatalf("first cache-ttl = %v, want PT10M", got)
	}

	writeFile(t, dir, "catalog-service.yml", "app:\n  cache-ttl: PT30M\n")
	second, err := store.Resolve("catalog-service", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("second Resolve error: %v", err)
	}
	if got := second.Merged["app"].(map[string]any)["cache-ttl"]; got != "PT30M" {
		t.Fatalf("second cache-ttl = %v, want PT30M", got)
	}
}

func TestDeepMergeAndSliceReplacement(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "application.yml", `
nested:
  a: 1
  b: 2
items:
  - one
  - two
  - three
`)
	writeFile(t, dir, "order-service.yml", `
nested:
  b: 20
  c: 30
items:
  - only-one
`)

	store := New(dir)
	resp, err := store.Resolve("order-service", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("Resolve error: %v", err)
	}

	nested := resp.Merged["nested"].(map[string]any)
	wantNested := map[string]any{"a": 1, "b": 20, "c": 30}
	if !reflect.DeepEqual(nested, wantNested) {
		t.Fatalf("merged.nested = %#v, want %#v", nested, wantNested)
	}

	items := resp.Merged["items"].([]any)
	wantItems := []any{"only-one"}
	if !reflect.DeepEqual(items, wantItems) {
		t.Fatalf("merged.items = %#v, want %#v", items, wantItems)
	}
}

func TestPlaceholderPassthroughRealConfigRepo(t *testing.T) {
	// Prefer ecommerce-platform-go/config-repo (../../config-repo from internal/configstore would be wrong;
	// relative to package dir it is ../../../config-repo). Also fall back to the frozen reference repo.
	candidates := []string{
		filepath.Join("..", "..", "..", "config-repo"),
		filepath.Join("..", "..", "..", "..", "ecommerce-platform", "config-repo"),
	}
	var repoDir string
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			repoDir = c
			break
		}
	}
	if repoDir == "" {
		t.Fatal("could not locate config-repo in workspace")
	}

	t.Setenv("AGENT_URL", "http://should-not-be-resolved:9999")

	store := New(repoDir)
	resp, err := store.Resolve("api-gateway", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("Resolve api-gateway/dev error: %v", err)
	}

	// Find api-gateway-dev.yml source and confirm verbatim ${AGENT_URL:...}.
	foundAgentPlaceholder := false
	foundSegmentEscape := false
	for _, ps := range resp.PropertySources {
		if val, ok := ps.Source["app.services.agent.url"]; ok {
			if val != "${AGENT_URL:http://localhost:8000}" {
				t.Fatalf("app.services.agent.url = %q, want verbatim ${AGENT_URL:http://localhost:8000}", val)
			}
			foundAgentPlaceholder = true
		}
		if routesRaw, ok := ps.Source["spring.cloud.gateway.server.webflux.routes"]; ok {
			routes, ok := routesRaw.([]any)
			if !ok {
				t.Fatalf("routes type = %T, want []any", routesRaw)
			}
			for _, r := range routes {
				rm, ok := r.(map[string]any)
				if !ok || rm["id"] != "analytics-agent" {
					continue
				}
				filters := rm["filters"].([]any)
				for _, f := range filters {
					if fs, ok := f.(string); ok && fs == `RewritePath=/api/analytics/(?<segment>.*), /api/$\{segment}` {
						foundSegmentEscape = true
					}
				}
			}
		}
	}

	if !foundAgentPlaceholder {
		t.Fatal("did not find app.services.agent.url in api-gateway/dev propertySources")
	}
	if !foundSegmentEscape {
		t.Fatal("did not find verbatim $\\{segment} RewritePath filter in api-gateway/dev")
	}
}

func TestMultiDocAndYamlExtension(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "demo.yaml", `
a: 1
b: 2
---
b: 20
c: 30
`)
	store := New(dir)
	resp, err := store.Resolve("demo", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("Resolve error: %v", err)
	}
	want := map[string]any{"a": 1, "b": 20, "c": 30}
	if !reflect.DeepEqual(resp.Merged, want) {
		t.Fatalf("merged = %#v, want %#v", resp.Merged, want)
	}
}

func TestRejectsUnsafeIdentifiers(t *testing.T) {
	dir := t.TempDir()
	store := New(dir)
	for _, bad := range []string{"..", "../secret", "a/b", `a\b`, "foo..bar"} {
		if _, err := store.Resolve(bad, []string{"dev"}, "main"); err == nil {
			t.Fatalf("expected error for application %q", bad)
		}
		if _, err := store.Resolve("ok", []string{bad}, "main"); err == nil {
			t.Fatalf("expected error for profile %q", bad)
		}
	}
}

func TestApplicationDeduplicatedWhenAppIsApplication(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "application.yml", "k: base\n")
	writeFile(t, dir, "application-dev.yml", "k: dev\n")

	store := New(dir)
	resp, err := store.Resolve("application", []string{"dev"}, "main")
	if err != nil {
		t.Fatalf("Resolve error: %v", err)
	}
	if len(resp.PropertySources) != 2 {
		t.Fatalf("got %d propertySources, want 2 (no duplicates)", len(resp.PropertySources))
	}
}

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}
