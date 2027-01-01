package security

import "strings"

// AntMatch implements Spring AntPathMatcher semantics for '/' delimited URL paths.
//   - '*' matches zero or more characters within a single path segment (never crosses '/')
//   - '?' matches a single character within a single path segment (never '/')
//   - '**' matches zero or more complete path segments
func AntMatch(pattern, path string) bool {
	patSegs := splitPath(pattern)
	pathSegs := splitPath(path)
	return matchSegments(patSegs, pathSegs)
}

func splitPath(p string) []string {
	parts := strings.Split(p, "/")
	out := make([]string, 0, len(parts))
	for _, s := range parts {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func matchSegments(pat, path []string) bool {
	pi, si := 0, 0
	starIdx := -1
	matchIdx := 0

	for si < len(path) {
		if pi < len(pat) && pat[pi] == "**" {
			starIdx = pi
			matchIdx = si
			pi++
		} else if pi < len(pat) && matchSegment(pat[pi], path[si]) {
			pi++
			si++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == "**" {
		pi++
	}
	return pi == len(pat)
}

func matchSegment(pat, s string) bool {
	if pat == "*" {
		return true
	}
	pi, si := 0, 0
	starIdx := -1
	matchIdx := 0

	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '?' || pat[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(pat) && pat[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '*' {
		pi++
	}
	return pi == len(pat)
}
