// Package pgtest starts a throwaway Postgres for tests, with testcontainers.
//
// Without a working Docker the test is skipped, unless FLOWGATE_REQUIRE_DOCKER=1
// (set in CI), where it fails instead. FLOWGATE_SKIP_DOCKER=1 always skips:
// Windows CI runners can only run Windows containers.
package pgtest

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Image is the Postgres image tests run against. Keep it in step with
// docker-compose.yml.
const Image = "postgres:16.13-alpine"

// URL starts a Postgres container for the test and returns its connection URL.
// The container is removed when the test ends.
func URL(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWGATE_SKIP_DOCKER") == "1" {
		t.Skip("FLOWGATE_SKIP_DOCKER=1")
	}
	if os.Getenv("FLOWGATE_REQUIRE_DOCKER") != "1" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	ctx := context.Background()
	c, err := postgres.Run(ctx, Image,
		postgres.WithDatabase("flowgate"),
		postgres.WithUsername("flowgate"),
		postgres.WithPassword("flowgate"),
		postgres.BasicWaitStrategies(),
	)
	testcontainers.CleanupContainer(t, c)
	require.NoError(t, err)
	url, err := c.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return url
}
