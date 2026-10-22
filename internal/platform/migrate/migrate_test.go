package migrate

import (
	"database/sql"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/platform/db"
	"github.com/0xuntamed/flowgate/internal/platform/pgtest"
	"github.com/0xuntamed/flowgate/migrations"
)

// T0-14: the runner on a real Postgres.
func TestMigrations(t *testing.T) {
	url := pgtest.URL(t)
	admin := open(t, url)
	_, err := admin.ExecContext(t.Context(), `CREATE DATABASE fixture`)
	require.NoError(t, err)

	t.Run("embedded migrations", func(t *testing.T) {
		pool, err := db.Open(t.Context(), url)
		require.NoError(t, err)
		defer pool.Close()
		check := db.PoolChecker{Pool: pool}

		v, err := check.Check(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int64(0), v, "no migrations yet")

		files, err := fs.Glob(migrations.FS, "*.sql")
		require.NoError(t, err)
		latest := int64(len(files)) // files are numbered 00001, 00002, ...

		v, err = Up(t.Context(), admin, migrations.FS)
		require.NoError(t, err)
		assert.Equal(t, latest, v)

		v, err = Up(t.Context(), admin, migrations.FS)
		require.NoError(t, err, "a second up does nothing")
		assert.Equal(t, latest, v)

		st, err := Status(t.Context(), admin, migrations.FS)
		require.NoError(t, err)
		require.Len(t, st, len(files))
		for _, s := range st {
			assert.Equal(t, goose.StateApplied, s.State, s.Source.Path)
		}

		v, err = check.Check(t.Context())
		require.NoError(t, err)
		assert.Equal(t, latest, v, "the checker sees the applied version")
	})

	t.Run("migrations that create tables", func(t *testing.T) {
		fixture := open(t, strings.Replace(url, "/flowgate?", "/fixture?", 1))
		fsys := fstest.MapFS{
			"00001_a.sql": {Data: []byte("-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n")},
			"00002_b.sql": {Data: []byte("-- +goose Up\nCREATE TABLE b (id int);\n-- +goose Down\nDROP TABLE b;\n")},
		}
		v, err := Up(t.Context(), fixture, fsys)
		require.NoError(t, err)
		assert.Equal(t, int64(2), v)

		var name sql.NullString
		require.NoError(t, fixture.QueryRowContext(t.Context(), `SELECT to_regclass('b')::text`).Scan(&name))
		assert.Equal(t, "b", name.String)
	})
}

func open(t *testing.T, url string) *sql.DB {
	t.Helper()
	d, err := Open(url)
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	return d
}
