package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"
	"regexp"
	"sort"
	"strconv"

	"github.com/ecommerce/user-service/migrations"
)

var migrationFileRe = regexp.MustCompile(`^V(\d+)__.+\.sql$`)

type migrationFile struct {
	versionNum int
	version    string
	name       string
	sql        string
}

// Run applies embedded Flyway-named SQL migrations (`V<n>__*.sql`) to db inside transactions,
// tracking applied versions in `go_schema_migrations`. If `flyway_schema_history` already records
// a version with `success = true`, it marks that version as applied in `go_schema_migrations`
// without re-executing its SQL.
func Run(ctx context.Context, db *sql.DB, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	return RunFS(ctx, db, migrations.FS, logger)
}

// RunFS applies SQL migrations from the given fs.FS (useful for tests).
func RunFS(ctx context.Context, db *sql.DB, fsys fs.FS, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS go_schema_migrations (
			version    VARCHAR(64) PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`); err != nil {
		return fmt.Errorf("ensure go_schema_migrations table: %w", err)
	}

	applied, err := loadApplied(ctx, db)
	if err != nil {
		return err
	}
	flywayApplied, err := loadFlywayHistory(ctx, db)
	if err != nil {
		return err
	}

	files, err := collectMigrations(fsys)
	if err != nil {
		return err
	}

	for _, mf := range files {
		if applied[mf.version] {
			continue
		}
		if flywayApplied[mf.version] {
			if _, err := db.ExecContext(ctx,
				`INSERT INTO go_schema_migrations (version) VALUES ($1) ON CONFLICT (version) DO NOTHING`,
				mf.version,
			); err != nil {
				return fmt.Errorf("adopt flyway version %s: %w", mf.version, err)
			}
			logger.Info("adopted existing flyway migration version", "version", mf.version, "file", mf.name)
			continue
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration tx %s: %w", mf.name, err)
		}
		if _, err := tx.ExecContext(ctx, mf.sql); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("execute migration %s: %w", mf.name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO go_schema_migrations (version) VALUES ($1)`,
			mf.version,
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", mf.name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", mf.name, err)
		}
		logger.Info("applied migration", "version", mf.version, "file", mf.name)
	}

	return nil
}

func loadApplied(ctx context.Context, db *sql.DB) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT version FROM go_schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("query go_schema_migrations: %w", err)
	}
	defer rows.Close()

	res := make(map[string]bool)
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("scan go_schema_migrations: %w", err)
		}
		res[v] = true
	}
	return res, rows.Err()
}

func loadFlywayHistory(ctx context.Context, db *sql.DB) (map[string]bool, error) {
	var exists bool
	if err := db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'flyway_schema_history'
		)
	`).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check flyway_schema_history existence: %w", err)
	}
	res := make(map[string]bool)
	if !exists {
		return res, nil
	}

	rows, err := db.QueryContext(ctx, `
		SELECT version FROM flyway_schema_history
		WHERE success = true AND version IS NOT NULL
	`)
	if err != nil {
		return nil, fmt.Errorf("query flyway_schema_history: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("scan flyway_schema_history: %w", err)
		}
		res[v] = true
	}
	return res, rows.Err()
}

func collectMigrations(fsys fs.FS) ([]migrationFile, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations dir: %w", err)
	}
	var out []migrationFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		m := migrationFileRe.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		num, err := strconv.Atoi(m[1])
		if err != nil {
			return nil, fmt.Errorf("parse migration version %s: %w", e.Name(), err)
		}
		data, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", e.Name(), err)
		}
		out = append(out, migrationFile{
			versionNum: num,
			version:    m[1],
			name:       e.Name(),
			sql:        string(data),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].versionNum < out[j].versionNum
	})
	return out, nil
}
