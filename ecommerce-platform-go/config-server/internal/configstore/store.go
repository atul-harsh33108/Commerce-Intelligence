package configstore

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	// DefaultConfigRepo is the fallback config-repo directory relative to config-server/.
	DefaultConfigRepo = "../config-repo"
	// DefaultProfile is used when no profile is specified in the request.
	DefaultProfile = "dev"
	// DefaultLabel is used when no label is specified in the request.
	DefaultLabel = "main"
)

// ErrInvalidIdentifier is returned when an application name or profile contains unsafe path characters.
var ErrInvalidIdentifier = errors.New("invalid application or profile identifier")

// PropertySource matches Spring Cloud Config's propertySources entry shape.
type PropertySource struct {
	Name   string         `json:"name"`
	Source map[string]any `json:"source"`
}

// EnvironmentResponse matches Spring Cloud Config's response with an added deep-merged view.
type EnvironmentResponse struct {
	Name            string           `json:"name"`
	Profiles        []string         `json:"profiles"`
	Label           string           `json:"label"`
	PropertySources []PropertySource `json:"propertySources"`
	Merged          map[string]any   `json:"merged"`
}

// RepoStatus describes the readability and contents of the configured config-repo directory.
type RepoStatus struct {
	Path  string
	Files []string
	Err   error
}

// Store reads YAML configuration files fresh from a local directory on every request.
type Store struct {
	repoDir string
}

// StripFilePrefix strips an optional file:// or file: prefix from a CONFIG_REPO value.
// Empty values fall back to DefaultConfigRepo.
func StripFilePrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DefaultConfigRepo
	}
	switch {
	case strings.HasPrefix(s, "file:///"):
		// Preserve the leading slash for POSIX absolute paths (file:///config-repo -> /config-repo).
		return strings.TrimPrefix(s, "file://")
	case strings.HasPrefix(s, "file://"):
		return strings.TrimPrefix(s, "file://")
	case strings.HasPrefix(s, "file:"):
		return strings.TrimPrefix(s, "file:")
	default:
		return s
	}
}

// New constructs a Store rooted at the given path (after stripping any file: prefix).
func New(rawRepoPath string) *Store {
	return &Store{repoDir: StripFilePrefix(rawRepoPath)}
}

// RepoDir returns the normalized config-repo directory path.
func (s *Store) RepoDir() string {
	return s.repoDir
}

// Status inspects the config-repo directory and lists available .yml/.yaml files.
func (s *Store) Status() RepoStatus {
	entries, err := os.ReadDir(s.repoDir)
	if err != nil {
		return RepoStatus{Path: s.repoDir, Err: err}
	}
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		lower := strings.ToLower(name)
		if strings.HasSuffix(lower, ".yml") || strings.HasSuffix(lower, ".yaml") {
			files = append(files, name)
		}
	}
	sort.Strings(files)
	return RepoStatus{Path: s.repoDir, Files: files}
}

// ParseProfiles splits a comma-separated profile string, trims whitespace, drops empties,
// and defaults to []string{"dev"} when nothing remains.
func ParseProfiles(raw string) []string {
	parts := strings.Split(raw, ",")
	profiles := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			profiles = append(profiles, trimmed)
		}
	}
	if len(profiles) == 0 {
		return []string{DefaultProfile}
	}
	return profiles
}

// Resolve reads all matching YAML files fresh from disk for (application, profiles, label)
// and returns both Spring Cloud Config's highest-first propertySources and a deep-merged map.
//
// Exact Spring Cloud Config precedence (highest to lowest):
//  1. {application}-{profile}.yml (profiles iterated in reverse so later profile wins)
//  2. application-{profile}.yml   (profiles iterated in reverse so later profile wins)
//  3. {application}.yml
//  4. application.yml
func (s *Store) Resolve(application string, profiles []string, label string) (*EnvironmentResponse, error) {
	application = strings.TrimSpace(application)
	if !isSafeName(application) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidIdentifier, application)
	}

	resolvedProfiles := make([]string, 0, len(profiles))
	for _, p := range profiles {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		if !isSafeName(trimmed) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidIdentifier, trimmed)
		}
		resolvedProfiles = append(resolvedProfiles, trimmed)
	}
	if len(resolvedProfiles) == 0 {
		resolvedProfiles = []string{DefaultProfile}
	}

	label = strings.TrimSpace(label)
	if label == "" {
		label = DefaultLabel
	}

	candidates := candidateBases(application, resolvedProfiles)

	type loadedFile struct {
		path   string
		nested map[string]any
		flat   map[string]any
	}

	loaded := make([]loadedFile, 0, len(candidates))
	for _, base := range candidates {
		path, found, err := s.findYAMLFile(base)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		nested, err := readYAMLFile(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		flat := make(map[string]any)
		flattenMap("", nested, flat)
		loaded = append(loaded, loadedFile{
			path:   path,
			nested: nested,
			flat:   flat,
		})
	}

	sources := make([]PropertySource, 0, len(loaded))
	for _, lf := range loaded {
		sources = append(sources, PropertySource{
			Name:   lf.path,
			Source: lf.flat,
		})
	}

	// Build merged view from lowest precedence to highest so higher sources override.
	merged := make(map[string]any)
	for i := len(loaded) - 1; i >= 0; i-- {
		deepMerge(merged, loaded[i].nested)
	}

	return &EnvironmentResponse{
		Name:            application,
		Profiles:        resolvedProfiles,
		Label:           label,
		PropertySources: sources,
		Merged:          merged,
	}, nil
}

func isSafeName(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return !strings.ContainsAny(s, "/\\") && !strings.Contains(s, "..")
}

// candidateBases returns deduplicated file base names ordered highest precedence first.
func candidateBases(application string, profiles []string) []string {
	bases := make([]string, 0, len(profiles)*2+2)
	add := func(name string) {
		if !slices.Contains(bases, name) {
			bases = append(bases, name)
		}
	}

	// 1. {application}-{profile} (later profiles win, so iterate in reverse)
	for i := len(profiles) - 1; i >= 0; i-- {
		add(application + "-" + profiles[i])
	}
	// 2. application-{profile} (later profiles win, so iterate in reverse)
	for i := len(profiles) - 1; i >= 0; i-- {
		add("application-" + profiles[i])
	}
	// 3. {application}
	add(application)
	// 4. application
	add("application")

	return bases
}

func (s *Store) findYAMLFile(base string) (string, bool, error) {
	for _, ext := range []string{".yml", ".yaml"} {
		full := filepath.Join(s.repoDir, base+ext)
		info, err := os.Stat(full)
		if err == nil {
			if !info.IsDir() {
				return full, true, nil
			}
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", false, fmt.Errorf("stat %s: %w", full, err)
		}
	}
	return "", false, nil
}

// readYAMLFile decodes one or more YAML documents from path WITHOUT resolving ${VAR:default}
// placeholders. Later documents in the same file deep-merge over earlier ones.
func readYAMLFile(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	result := make(map[string]any)
	dec := yaml.NewDecoder(bytes.NewReader(data))
	for {
		var doc any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode yaml: %w", err)
		}
		if doc == nil {
			continue
		}
		normalized := normalizeValue(doc)
		if m, ok := normalized.(map[string]any); ok {
			deepMerge(result, m)
		}
	}
	return result, nil
}

// normalizeValue recursively converts yaml.v3 decoded values into JSON-safe types
// (map[string]any, []any, scalars) while leaving strings completely untouched.
func normalizeValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeValue(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[fmt.Sprint(k)] = normalizeValue(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeValue(item)
		}
		return out
	default:
		return x
	}
}

// flattenMap flattens nested maps using dot notation while preserving leaf scalar and slice types.
func flattenMap(prefix string, src map[string]any, dst map[string]any) {
	for k, v := range src {
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		if nested, ok := v.(map[string]any); ok {
			if len(nested) == 0 {
				dst[fullKey] = map[string]any{}
				continue
			}
			flattenMap(fullKey, nested, dst)
			continue
		}
		dst[fullKey] = cloneValue(v)
	}
}

// deepMerge merges src into dst recursively: nested maps merge, while slices and scalars replace wholesale.
func deepMerge(dst, src map[string]any) {
	for k, srcVal := range src {
		srcMap, srcIsMap := srcVal.(map[string]any)
		if dstVal, exists := dst[k]; exists && srcIsMap {
			if dstMap, dstIsMap := dstVal.(map[string]any); dstIsMap {
				deepMerge(dstMap, srcMap)
				continue
			}
		}
		dst[k] = cloneValue(srcVal)
	}
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = cloneValue(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	default:
		return x
	}
}
