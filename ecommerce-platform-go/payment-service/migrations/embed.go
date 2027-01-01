package migrations

import "embed"

// Files embeds all Flyway-compatible SQL migrations (V1..V3).
//
//go:embed V*.sql
var Files embed.FS
