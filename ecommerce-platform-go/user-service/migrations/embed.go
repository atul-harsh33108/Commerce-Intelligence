package migrations

import "embed"

// FS embeds the exact Flyway-compatible SQL migrations (V*.sql) for user-service.
//
//go:embed *.sql
var FS embed.FS
