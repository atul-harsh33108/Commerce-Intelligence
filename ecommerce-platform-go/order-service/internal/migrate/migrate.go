package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strconv"
	"strings"
)

type Migration struct {
	Version    string
	VersionNum int
	Filename   string
	SQL        string
}

// Run applies embedded SQL migrations (V*.sql) in numeric version order inside individual
// transactions, tracking state in go_schema_migrations.
// If flyway_schema_history already records a version with success=true, it is skipped
// and recorded in go_schema_migrations without re-executing the DDL.
func Run(ctx context.Context, db *sql.DB, fsys fs.FS, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	migs, err := loadMigrations(fsys)
	if err != nil {
		return err
	}
	if len(migs) == 0 {
		return nil
	}

	// Acquire a session-level advisory lock so concurrent replicas or parallel test packages
	// cannot race on CREATE TABLE go_schema_migrations or Flyway-style DDL execution.
	const migrationLockID int64 = 8084001
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration conn: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, migrationLockID); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockID)
	}()

	const createTable = `
CREATE TABLE IF NOT EXISTS go_schema_migrations (
    version    VARCHAR(50)  PRIMARY KEY,
    filename   VARCHAR(255) NOT NULL,
    applied_at TIMESTAMPTZ  NOT NULL DEFAULT now()
)`
	if _, err := conn.ExecContext(ctx, createTable); err != nil {
		return fmt.Errorf("create go_schema_migrations: %w", err)
	}

	applied, err := loadAppliedVersions(ctx, conn, "go_schema_migrations", "SELECT version FROM go_schema_migrations")
	if err != nil {
		return fmt.Errorf("read go_schema_migrations: %w", err)
	}

	flywayApplied := map[string]bool{}
	var flywayTable sql.NullString
	if err := conn.QueryRowContext(ctx, `SELECT to_regclass('public.flyway_schema_history')`).Scan(&flywayTable); err != nil {
		return fmt.Errorf("check flyway_schema_history: %w", err)
	}
	if flywayTable.Valid && flywayTable.String != "" {
		flywayApplied, err = loadAppliedVersions(
			ctx, conn, "flyway_schema_history",
			`SELECT version FROM flyway_schema_history WHERE success = true AND version IS NOT NULL`,
		)
		if err != nil {
			return fmt.Errorf("read flyway_schema_history: %w", err)
		}
	}

	for _, m := range migs {
		if applied[m.Version] {
			continue
		}
		if flywayApplied[m.Version] {
			if _, err := conn.ExecContext(ctx,
				`INSERT INTO go_schema_migrations (version, filename) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING`,
				m.Version, m.Filename,
			); err != nil {
				return fmt.Errorf("record flyway-applied migration %s: %w", m.Filename, err)
			}
			logger.Info("migration already applied by Flyway; recorded in go_schema_migrations",
				"version", m.Version, "file", m.Filename)
			continue
		}

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration tx %s: %w", m.Filename, err)
		}
		if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("execute migration %s: %w", m.Filename, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO go_schema_migrations (version, filename) VALUES ($1, $2)`,
			m.Version, m.Filename,
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", m.Filename, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", m.Filename, err)
		}
		logger.Info("applied migration", "version", m.Version, "file", m.Filename)
	}
	return nil
}

func loadAppliedVersions(ctx context.Context, db *sql.Conn, tableName, query string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", tableName, err)
	}
	defer rows.Close()

	res := make(map[string]bool)
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("scan %s version: %w", tableName, err)
		}
		res[v] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

func loadMigrations(fsys fs.FS) ([]Migration, error) {
	entries, err := fs.Glob(fsys, "V*.sql")
	if err != nil {
		return nil, fmt.Errorf("glob migrations: %w", err)
	}
	migs := make([]Migration, 0, len(entries))
	for _, name := range entries {
		version, verNum, ok := ParseVersion(name)
		if !ok {
			continue
		}
		content, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		migs = append(migs, Migration{
			Version:    version,
			VersionNum: verNum,
			Filename:   name,
			SQL:        string(content),
		})
	}
	sort.Slice(migs, func(i, j int) bool {
		if migs[i].VersionNum != migs[j].VersionNum {
			return migs[i].VersionNum < migs[j].VersionNum
		}
		return migs[i].Filename < migs[j].Filename
	})
	return migs, nil
}

// ParseVersion extracts the version prefix from a Flyway-style filename like "V2__outbox.sql".
func ParseVersion(filename string) (string, int, bool) {
	if !strings.HasPrefix(filename, "V") || !strings.HasSuffix(filename, ".sql") {
		return "", 0, false
	}
	ver, _, found := strings.Cut(filename[1:], "__")
	if !found || ver == "" {
		return "", 0, false
	}
	n, err := strconv.Atoi(ver)
	if err != nil {
		return ver, 0, false
	}
	return ver, n, true
}
