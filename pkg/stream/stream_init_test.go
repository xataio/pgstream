// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	migratorlib "github.com/xataio/pgstream/internal/migrator"
	"github.com/xataio/pgstream/internal/testcontainers"
)

var testPGURL string

func TestMain(m *testing.M) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") != "" {
		ctx := context.Background()
		cleanup, err := testcontainers.SetupPostgresContainer(ctx, &testPGURL, testcontainers.Postgres14, "../../pkg/stream/integration/config/postgresql.conf")
		if err != nil {
			panic(err)
		}
		defer cleanup()
	}

	os.Exit(m.Run())
}

func TestInit_Upgrade_WithV09xState(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test")
	}

	ctx := context.Background()

	// Set up v0.9.x state
	conn, err := pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	setupV09xState(t, ctx, conn)

	// Run Init with Upgrade=true and MigrationsOnly=true (to avoid
	// needing wal2json for replication slot creation)
	err = Init(ctx, &InitConfig{
		PostgresURL:    testPGURL,
		Upgrade:        true,
		MigrationsOnly: true,
	})
	require.NoError(t, err)

	// Verify v0.9.x objects are removed
	assertObjectNotExists(t, ctx, conn, "table", "pgstream", "schema_log")
	assertObjectNotExists(t, ctx, conn, "table", "pgstream", "schema_migrations")

	// Verify v1.0 migration tables exist
	assertObjectExists(t, ctx, conn, "table", "pgstream", "schema_migrations_core")
}

func TestInit_Upgrade_NoV09xState(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test")
	}

	ctx := context.Background()

	// Clean up any prior state
	conn, err := pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	cleanupAllState(t, ctx, conn)
	conn.Close(ctx)

	// Run Init with Upgrade=true on a clean DB
	err = Init(ctx, &InitConfig{
		PostgresURL:    testPGURL,
		Upgrade:        true,
		MigrationsOnly: true,
	})
	require.NoError(t, err)

	conn, err = pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	// Verify v1.0 state was created
	assertObjectExists(t, ctx, conn, "table", "pgstream", "schema_migrations_core")
}

func TestInit_Upgrade_Idempotent(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test")
	}

	ctx := context.Background()

	// Clean up any prior state
	conn, err := pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	cleanupAllState(t, ctx, conn)
	conn.Close(ctx)

	cfg := &InitConfig{
		PostgresURL:    testPGURL,
		Upgrade:        true,
		MigrationsOnly: true,
	}

	// First run
	err = Init(ctx, cfg)
	require.NoError(t, err)

	// Second run — should be a no-op, no errors
	err = Init(ctx, cfg)
	require.NoError(t, err)

	conn, err = pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	assertObjectExists(t, ctx, conn, "table", "pgstream", "schema_migrations_core")
}

func TestInit_Upgrade_WithInjector(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test")
	}

	ctx := context.Background()

	// Clean up any prior state and set up v0.9.x state.
	//
	// v0.9.x has no pgstream.table_ids: the table arrives with the injector
	// migrations, which post-date it. Seeding one here would not reproduce any
	// deployment that can exist, and a hand-made one whose shape differs from
	// the migration's is worse than nothing — CREATE TABLE IF NOT EXISTS then
	// keeps the wrong definition, and the migration fails building
	// create_table_mapping against a table with no oid column.
	conn, err := pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	cleanupAllState(t, ctx, conn)
	setupV09xState(t, ctx, conn)
	conn.Close(ctx)

	// Run Init with Upgrade and injector enabled
	err = Init(ctx, &InitConfig{
		PostgresURL:               testPGURL,
		Upgrade:                   true,
		MigrationsOnly:            true,
		InjectorMigrationsEnabled: true,
	})
	require.NoError(t, err)

	conn, err = pgx.Connect(ctx, testPGURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	// Verify v0.9.x objects are removed
	assertObjectNotExists(t, ctx, conn, "table", "pgstream", "schema_log")
	assertObjectNotExists(t, ctx, conn, "table", "pgstream", "schema_migrations")

	// Verify injector migration table exists
	assertObjectExists(t, ctx, conn, "table", "pgstream", "schema_migrations_injector")

	// The injector migrations really ran against the upgraded schema, rather
	// than being skipped over a pre-existing table: table_ids has to carry the
	// oid column that create_table_mapping inserts into. A table left behind in
	// some other shape would still satisfy assertObjectExists.
	assertObjectExists(t, ctx, conn, "table", "pgstream", "table_ids")
	assertColumnExists(t, ctx, conn, "pgstream", "table_ids", "id")
	assertColumnExists(t, ctx, conn, "pgstream", "table_ids", "oid")
}

func TestWithUpgrade(t *testing.T) {
	t.Parallel()

	cfg := &InitConfig{}
	WithUpgrade()(cfg)
	require.True(t, cfg.Upgrade)
}

func TestWithForce(t *testing.T) {
	t.Parallel()

	cfg := &InitConfig{}
	WithForce()(cfg)
	require.True(t, cfg.Force)
}

func TestWithSlotOnly(t *testing.T) {
	t.Parallel()

	cfg := &InitConfig{}
	WithSlotOnly()(cfg)
	require.True(t, cfg.SlotOnly)
}

// TestInit_ConflictingRestrictions checks conflicting flags are rejected rather
// than one silently winning. Each pair selects disjoint halves of the work, so
// asking for both is always a configuration mistake: --migrations-only is the
// complement of --slot-only, and --upgrade only cleans up schema state that
// --slot-only skips entirely.
func TestInit_ConflictingRestrictions(t *testing.T) {
	t.Parallel()

	const url = "postgres://user:pass@localhost:5432/db"

	tests := []struct {
		name    string
		cfg     *InitConfig
		wantErr error
	}{
		{
			name:    "migrations-only with slot-only",
			cfg:     &InitConfig{PostgresURL: url, MigrationsOnly: true, SlotOnly: true},
			wantErr: errMigrationsAndSlotOnly,
		},
		{
			name:    "upgrade with slot-only",
			cfg:     &InitConfig{PostgresURL: url, Upgrade: true, SlotOnly: true},
			wantErr: errUpgradeAndSlotOnly,
		},
		{
			name:    "force with slot-only",
			cfg:     &InitConfig{PostgresURL: url, Force: true, SlotOnly: true},
			wantErr: errForceAndSlotOnly,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// no connection is attempted: the conflict is caught before any I/O
			require.ErrorIs(t, Init(context.Background(), tc.cfg), tc.wantErr)
			require.ErrorIs(t, Destroy(context.Background(), tc.cfg), tc.wantErr)
		})
	}
}

func TestDestroy_DirtyMigrations(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test")
	}

	tests := []struct {
		name           string
		migrationsOnly bool
		force          bool

		wantErr    error
		wantSchema bool
	}{
		{
			name:           "migrations only, without force",
			migrationsOnly: true,
			wantErr:        migratorlib.ErrDirty,
			wantSchema:     true,
		},
		{
			name:           "migrations only, with force",
			migrationsOnly: true,
			force:          true,
			wantSchema:     true,
		},
		{
			name:       "full destroy, without force",
			wantErr:    migratorlib.ErrDirty,
			wantSchema: true,
		},
		{
			name:  "full destroy, with force",
			force: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn, err := pgx.Connect(ctx, testPGURL)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close(ctx) })

			cleanupAllState(t, ctx, conn)
			t.Cleanup(func() { cleanupAllState(t, ctx, conn) })
			setupFailedCoreMigration2(t, ctx, conn)

			err = Destroy(ctx, &InitConfig{
				PostgresURL:    testPGURL,
				MigrationsOnly: tc.migrationsOnly,
				Force:          tc.force,
			})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assertMigrationVersion(t, ctx, conn, "schema_migrations_core", 2, true)
				return
			}
			require.NoError(t, err)

			require.Equal(t, tc.wantSchema, schemaExists(t, ctx, conn, "pgstream"))
			require.Zero(t, countPGStreamEventTriggers(t, ctx, conn))
			assertFunctionNotExists(t, ctx, conn, "pgstream", "emit_ddl")
			assertFunctionNotExists(t, ctx, conn, "pgstream", "is_system_schema")
			assertObjectNotExists(t, ctx, conn, "table", "pgstream", "schema_migrations_core")
		})
	}
}

// setupFailedCoreMigration2 leaves the database as a failed core migration 2
// does: the version table records version 2 as dirty, and the database has
// only the objects of migration 1, since the failed migration rolled back.
func setupFailedCoreMigration2(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()

	require.NoError(t, Init(ctx, &InitConfig{PostgresURL: testPGURL, MigrationsOnly: true}))

	statements := []string{
		"DROP EVENT TRIGGER pgstream_emit_ddl_drop",
		"DROP EVENT TRIGGER pgstream_emit_ddl_command_end",
		"DROP FUNCTION pgstream.emit_ddl()",
		"DROP FUNCTION pgstream.get_table_metadata",
		"UPDATE pgstream.schema_migrations_core SET version = 2, dirty = true",
	}
	for _, stmt := range statements {
		_, err := conn.Exec(ctx, stmt)
		require.NoError(t, err)
	}
}

func assertMigrationVersion(t *testing.T, ctx context.Context, conn *pgx.Conn, table string, wantVersion int64, wantDirty bool) {
	t.Helper()

	var version int64
	var dirty bool
	err := conn.QueryRow(ctx, fmt.Sprintf("SELECT version, dirty FROM pgstream.%s", table)).Scan(&version, &dirty)
	require.NoError(t, err)
	require.Equal(t, wantVersion, version)
	require.Equal(t, wantDirty, dirty)
}

func schemaExists(t *testing.T, ctx context.Context, conn *pgx.Conn, schema string) bool {
	t.Helper()

	var exists bool
	err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, schema).Scan(&exists)
	require.NoError(t, err)
	return exists
}

func countPGStreamEventTriggers(t *testing.T, ctx context.Context, conn *pgx.Conn) int {
	t.Helper()

	var count int
	err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_event_trigger WHERE evtname LIKE 'pgstream%'`).Scan(&count)
	require.NoError(t, err)
	return count
}

func assertFunctionNotExists(t *testing.T, ctx context.Context, conn *pgx.Conn, schema, name string) {
	t.Helper()

	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.proname = $2)`,
		schema, name).Scan(&exists)
	require.NoError(t, err)
	require.False(t, exists, "function %s.%s should not exist", schema, name)
}

// setupV09xState creates the database objects that v0.9.x would have created.
func setupV09xState(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()

	statements := []string{
		"CREATE SCHEMA IF NOT EXISTS pgstream",
		"CREATE TABLE IF NOT EXISTS pgstream.schema_migrations (version bigint PRIMARY KEY, dirty boolean NOT NULL)",
		"CREATE TABLE IF NOT EXISTS pgstream.schema_log (id serial PRIMARY KEY, version text)",
		`CREATE OR REPLACE FUNCTION pgstream.log_schema() RETURNS event_trigger AS $$ BEGIN END; $$ LANGUAGE plpgsql`,
		`CREATE OR REPLACE FUNCTION pgstream.get_schema(p_name text) RETURNS text AS $$ BEGIN RETURN ''; END; $$ LANGUAGE plpgsql`,
		`CREATE OR REPLACE FUNCTION pgstream.refresh_schema() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql`,
		`DROP EVENT TRIGGER IF EXISTS pgstream_log_schema_create_alter_table`,
		`CREATE EVENT TRIGGER pgstream_log_schema_create_alter_table ON ddl_command_end EXECUTE FUNCTION pgstream.log_schema()`,
		`DROP EVENT TRIGGER IF EXISTS pgstream_log_schema_drop_schema_table`,
		`CREATE EVENT TRIGGER pgstream_log_schema_drop_schema_table ON sql_drop EXECUTE FUNCTION pgstream.log_schema()`,
	}

	for _, stmt := range statements {
		_, err := conn.Exec(ctx, stmt)
		require.NoError(t, err, "failed to execute: %s", stmt)
	}
}

// cleanupAllState drops the pgstream schema and any event triggers.
func cleanupAllState(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()

	statements := []string{
		"DROP EVENT TRIGGER IF EXISTS pgstream_log_schema_create_alter_table",
		"DROP EVENT TRIGGER IF EXISTS pgstream_log_schema_drop_schema_table",
		"DROP SCHEMA IF EXISTS pgstream CASCADE",
	}
	for _, stmt := range statements {
		_, err := conn.Exec(ctx, stmt)
		require.NoError(t, err)
	}
}

func assertObjectExists(t *testing.T, ctx context.Context, conn *pgx.Conn, objectType, schema, name string) {
	t.Helper()

	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)`,
		schema, name).Scan(&exists)
	require.NoError(t, err)
	require.True(t, exists, "%s %s.%s should exist", objectType, schema, name)
}

func assertColumnExists(t *testing.T, ctx context.Context, conn *pgx.Conn, schema, table, column string) {
	t.Helper()

	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = $1 AND table_name = $2 AND column_name = $3
		)`,
		schema, table, column).Scan(&exists)
	require.NoError(t, err)
	require.True(t, exists, "column %s.%s.%s should exist", schema, table, column)
}

func assertObjectNotExists(t *testing.T, ctx context.Context, conn *pgx.Conn, objectType, schema, name string) {
	t.Helper()

	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)`,
		schema, name).Scan(&exists)
	require.NoError(t, err)
	require.False(t, exists, "%s %s.%s should not exist", objectType, schema, name)
}
