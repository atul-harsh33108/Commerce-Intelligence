package migrations

import "embed"

// Files holds the embedded PostgreSQL DDL migrations (V1__init.sql .. V3__outbox_traceparent.sql).
//
//go:embed V*.sql
var Files embed.FS
