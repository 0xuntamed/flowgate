// Package migrate applies SQL schema migrations with goose.
//
// Only `flowgate migrate` runs migrations. `flowgate serve` never does, so
// several instances can never race on the schema.
package migrate

import (
	"context"
	"database/sql"
	"io/fs"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
	"github.com/pressly/goose/v3"
)

// Open returns a database/sql handle over pgx, which goose needs.
func Open(url string) (*sql.DB, error) { return sql.Open("pgx", url) }

// Up applies every pending migration in fsys and returns the schema version.
func Up(ctx context.Context, db *sql.DB, fsys fs.FS) (int64, error) {
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys)
	if err != nil {
		return 0, err
	}
	if _, err := p.Up(ctx); err != nil {
		return 0, err
	}
	return p.GetDBVersion(ctx)
}

// Status lists every migration in fsys with its state.
func Status(ctx context.Context, db *sql.DB, fsys fs.FS) ([]*goose.MigrationStatus, error) {
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys)
	if err != nil {
		return nil, err
	}
	return p.Status(ctx)
}
