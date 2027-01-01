package migrations

import "embed"

// Files embeds V1__init.sql, V2__outbox.sql, and V3__outbox_traceparent.sql.
//
//go:embed V*.sql
var Files embed.FS
