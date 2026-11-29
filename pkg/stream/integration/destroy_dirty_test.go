// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
	pgcoremigrations "github.com/xataio/pgstream/migrations/postgres/core"
	"github.com/xataio/pgstream/pkg/stream"
)

// TestDestroyDirtyCore verifies that stream.Destroy recovers when core
// migration 2 was left dirty (for example after init failed to create event
// triggers due to insufficient privileges).
func TestDestroyDirtyCore(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	ctx := context.Background()
	dbName := fmt.Sprintf("pgstream_dirty_%d", time.Now().UnixNano())
	execQuery(t, ctx, fmt.Sprintf("CREATE DATABASE %s", dbName))
	t.Cleanup(func() {
		execQuery(t, ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", dbName))
	})

	parsed, err := url.Parse(pgurl)
	require.NoError(t, err)
	parsed.Path = "/" + dbName
	dbURL := parsed.String()

	m1Up, err := pgcoremigrations.Asset("1_create_is_system_schema_function.up.sql")
	require.NoError(t, err)
	execQueryWithURL(t, ctx, dbURL, "CREATE SCHEMA pgstream")
	execQueryWithURL(t, ctx, dbURL, string(m1Up))
	execQueryWithURL(t, ctx, dbURL, "CREATE TABLE pgstream.schema_migrations_core (version bigint NOT NULL PRIMARY KEY, dirty boolean NOT NULL)")
	execQueryWithURL(t, ctx, dbURL, "INSERT INTO pgstream.schema_migrations_core (version, dirty) VALUES (2, true)")

	err = stream.Destroy(ctx, &stream.InitConfig{
		PostgresURL:    dbURL,
		MigrationsOnly: true,
	})
	require.NoError(t, err)

	conn, err := pglib.NewConn(ctx, dbURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	var fnExists, tableExists bool
	err = conn.QueryRow(ctx, []any{&fnExists, &tableExists}, `
		SELECT
			EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pgstream' AND p.proname = 'is_system_schema'),
			EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'pgstream' AND table_name = 'schema_migrations_core')
	`)
	require.NoError(t, err)
	require.False(t, fnExists)
	require.False(t, tableExists)
}
