// Package dbtest gives tests a throwaway Postgres with every migration
// applied. It skips like pgtest does when Docker is not available.
package dbtest

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/platform/db"
	"github.com/0xuntamed/flowgate/internal/platform/migrate"
	"github.com/0xuntamed/flowgate/internal/platform/pgtest"
	"github.com/0xuntamed/flowgate/migrations"
)

// Pool starts Postgres, applies the migrations and returns a pool and the
// database URL. Both are cleaned up when the test ends.
func Pool(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	url := pgtest.URL(t)
	sqlDB, err := migrate.Open(url)
	require.NoError(t, err)
	_, err = migrate.Up(t.Context(), sqlDB, migrations.FS)
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())

	pool, err := db.Open(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool, url
}
