// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pglib "github.com/xataio/pgstream/internal/postgres"
	"github.com/xataio/pgstream/internal/testcontainers"
	"github.com/xataio/pgstream/pkg/anonymize"
	loglib "github.com/xataio/pgstream/pkg/log"
	pgwriter "github.com/xataio/pgstream/pkg/wal/processor/postgres"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

const anonymizeTestSchema = `
	CREATE TABLE public.users (id bigint PRIMARY KEY, email text, name text, data jsonb);
	CREATE TABLE public.orders (tenant int, id int, address text, PRIMARY KEY (tenant, id));
`

func TestAnonymize_Integration(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	ctx := context.Background()

	var sourceURL string
	cleanup, err := testcontainers.SetupPostgresContainer(ctx, &sourceURL, testcontainers.Postgres17)
	require.NoError(t, err)
	defer cleanup()

	sourceConn, err := pglib.NewConn(ctx, sourceURL)
	require.NoError(t, err)
	defer sourceConn.Close(ctx)

	_, err = sourceConn.Exec(ctx, anonymizeTestSchema)
	require.NoError(t, err)
	_, err = sourceConn.Exec(ctx, "CREATE DATABASE target")
	require.NoError(t, err)
	_, err = sourceConn.Exec(ctx, "SELECT pg_create_logical_replication_slot('anonymize_test_slot', 'test_decoding')")
	require.NoError(t, err)

	parsedURL, err := url.Parse(sourceURL)
	require.NoError(t, err)
	parsedURL.Path = "/target"
	targetURL := parsedURL.String()

	targetConn, err := pglib.NewConn(ctx, targetURL)
	require.NoError(t, err)
	defer targetConn.Close(ctx)

	_, err = targetConn.Exec(ctx, anonymizeTestSchema)
	require.NoError(t, err)

	const literal = "anonymized"
	literalRule := transformer.TransformerRules{
		Name:       "literal_string",
		Parameters: map[string]any{"literal": literal},
	}
	config := &Config{
		Listener: ListenerConfig{
			Postgres: &PostgresListenerConfig{URL: sourceURL},
		},
		Processor: ProcessorConfig{
			Postgres: &PostgresProcessorConfig{BatchWriter: pgwriter.Config{URL: targetURL}},
			Transformer: &transformer.Config{
				TransformerRules: []transformer.TableRules{
					{
						Schema: "public",
						Table:  "users",
						ColumnRules: map[string]transformer.TransformerRules{
							"email": literalRule,
							"name":  literalRule,
						},
					},
					{
						Schema: "public",
						Table:  "orders",
						ColumnRules: map[string]transformer.TransformerRules{
							"address": literalRule,
						},
					},
				},
			},
		},
	}
	config.Listener.Postgres.Replication.ReplicationSlotName = "anonymize_test_slot"

	resetTarget := func(t *testing.T) {
		t.Helper()
		_, err := targetConn.Exec(ctx, `
			DROP TABLE IF EXISTS pgstream.anonymize_progress;
			TRUNCATE public.users, public.orders;
			INSERT INTO public.users (id, email, name, data)
				SELECT i, 'user' || i || '@example.com', 'name' || i, jsonb_build_object('i', i)
				FROM generate_series(1, 2500) AS i;
			INSERT INTO public.users (id, email, name, data) VALUES (2501, NULL, 'name2501', 'null'::jsonb);
			INSERT INTO public.orders (tenant, id, address)
				SELECT t, i, 'address' || t || '-' || i
				FROM generate_series(1, 3) AS t, generate_series(1, 400) AS i;
		`)
		require.NoError(t, err)
	}

	countRows := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var count int
		require.NoError(t, targetConn.QueryRow(ctx, []any{&count}, query, args...))
		return count
	}

	run := func(columns ...string) ([]anonymize.TableResult, error) {
		return Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:   columns,
			BatchSize: 1000,
		})
	}

	t.Run("anonymizes the configured columns", func(t *testing.T) {
		resetTarget(t)

		results, err := run("public.users.email", "orders.address")
		require.NoError(t, err)
		require.Len(t, results, 2)
		require.Equal(t, int64(1200), results[0].RowsUpdated) // orders
		require.Equal(t, int64(2500), results[1].RowsUpdated) // users, the null email row is not updated

		require.Equal(t, 2500, countRows(t, "SELECT count(*) FROM public.users WHERE email = $1", literal))
		require.Equal(t, 1, countRows(t, "SELECT count(*) FROM public.users WHERE email IS NULL"))
		require.Equal(t, 1200, countRows(t, "SELECT count(*) FROM public.orders WHERE address = $1", literal))
		// the other columns are not changed
		require.Equal(t, 2501, countRows(t, "SELECT count(*) FROM public.users WHERE name = 'name' || id"))
		require.Equal(t, 2500, countRows(t, "SELECT count(*) FROM public.users WHERE data = jsonb_build_object('i', id)"))
		require.Equal(t, 1, countRows(t, "SELECT count(*) FROM public.users WHERE data = 'null'::jsonb"))

		// a second run does not anonymize the completed columns again
		results, err = run("public.users.email")
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, []string{"email"}, results[0].SkippedColumns)
		require.Equal(t, int64(0), results[0].RowsUpdated)
	})

	t.Run("resumes an interrupted run", func(t *testing.T) {
		resetTarget(t)
		_, err := run("public.users.email")
		require.NoError(t, err)

		// simulate a run of the name column that stopped after the row 1000:
		// the rows it did are marked, and must not be transformed again
		_, err = targetConn.Exec(ctx, `
			UPDATE public.users SET name = 'done' WHERE id <= 1000;
			INSERT INTO pgstream.anonymize_progress (schema_name, table_name, column_name, last_key, rows_updated)
				VALUES ('public', 'users', 'name', '{1000}', 1000);
		`)
		require.NoError(t, err)

		results, err := run("public.users.name")
		require.NoError(t, err)
		require.Equal(t, int64(1501), results[0].RowsUpdated)
		require.Equal(t, 1000, countRows(t, "SELECT count(*) FROM public.users WHERE name = 'done'"))
		require.Equal(t, 1501, countRows(t, "SELECT count(*) FROM public.users WHERE name = $1", literal))
		require.Equal(t, 2501, countRows(t, `SELECT rows_updated FROM pgstream.anonymize_progress WHERE column_name = 'name' AND completed_at IS NOT NULL`))
	})

	t.Run("rejects columns at different points of an interrupted run", func(t *testing.T) {
		resetTarget(t)
		_, err := targetConn.Exec(ctx, `
			CREATE SCHEMA IF NOT EXISTS pgstream;
			CREATE TABLE pgstream.anonymize_progress (schema_name text, table_name text, column_name text, last_key text[], rows_updated bigint NOT NULL DEFAULT 0, completed_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (schema_name, table_name, column_name));
			INSERT INTO pgstream.anonymize_progress (schema_name, table_name, column_name, last_key) VALUES ('public', 'users', 'name', '{1000}');
		`)
		require.NoError(t, err)

		_, err = run("public.users.email", "public.users.name")
		require.Error(t, err)
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.users WHERE email = $1 OR name = $1", literal))
	})

	t.Run("rejects a column without a rule", func(t *testing.T) {
		_, err := run("public.users.data")
		require.ErrorIs(t, err, errAnonymizeNoRule)
	})

	t.Run("rejects an active replication slot", func(t *testing.T) {
		resetTarget(t)
		replConn, err := pglib.NewReplicationConn(ctx, sourceURL)
		if err != nil {
			t.Skipf("cannot open a replication connection: %v", err)
		}
		defer replConn.Close(ctx)
		require.NoError(t, replConn.StartReplication(ctx, pglib.ReplicationConfig{
			SlotName:        "anonymize_test_slot",
			StartPos:        0,
			PluginArguments: nil,
		}))

		_, err = run("public.users.email")
		require.ErrorIs(t, err, anonymize.ErrReplicationActive)
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.users WHERE email = $1", literal))
	})

	t.Run("rejects a target that a pgstream process writes to", func(t *testing.T) {
		resetTarget(t)
		_, release, err := holdTargetWriteLock(ctx, loglib.NewNoopLogger(), config)
		require.NoError(t, err)
		defer release()

		_, err = run("public.users.email")
		require.ErrorIs(t, err, anonymize.ErrTargetInUse)
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.users WHERE email = $1", literal))
	})

	t.Run("keeps pgstream from starting while anonymize runs", func(t *testing.T) {
		lock, err := pglib.AcquireTargetWriteLock(ctx, targetURL, true)
		require.NoError(t, err)
		defer lock.Release(ctx)

		_, _, err = holdTargetWriteLock(ctx, loglib.NewNoopLogger(), config)
		require.ErrorIs(t, err, ErrTargetAnonymizing)
	})

	t.Run("pgstream processes share the lock", func(t *testing.T) {
		_, release1, err := holdTargetWriteLock(ctx, loglib.NewNoopLogger(), config)
		require.NoError(t, err)
		defer release1()
		_, release2, err := holdTargetWriteLock(ctx, loglib.NewNoopLogger(), config)
		require.NoError(t, err)
		require.NoError(t, release2())
	})

	t.Run("takes the lock with a target URL that only the connection pools accept", func(t *testing.T) {
		_, err := targetConn.Exec(ctx, "CREATE ROLE lock_test LOGIN PASSWORD '/pass'")
		require.NoError(t, err)

		lock, err := pglib.AcquireTargetWriteLock(ctx, "postgres://lock_test:/pass@"+parsedURL.Host+"/target?sslmode=disable&pool_max_conns=5", true)
		require.NoError(t, err)
		require.NoError(t, lock.Release(ctx))
	})

	t.Run("stops pgstream when anonymize takes a lost lock", func(t *testing.T) {
		defaultInterval := targetLockCheckInterval
		targetLockCheckInterval = 50 * time.Millisecond
		defer func() { targetLockCheckInterval = defaultInterval }()

		lockCtx, release, err := holdTargetWriteLock(ctx, loglib.NewNoopLogger(), config)
		require.NoError(t, err)
		defer release()

		// the session of the lock is lost, and anonymize takes the lock
		// before the watcher can take it again
		_, err = targetConn.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_locks
			WHERE locktype = 'advisory' AND classid = 1885827956 AND objid = 1 AND objsubid = 2`)
		require.NoError(t, err)
		lock, err := pglib.AcquireTargetWriteLock(ctx, targetURL, true)
		require.NoError(t, err)
		defer lock.Release(ctx)

		select {
		case <-lockCtx.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("the context was not cancelled after the lock was lost")
		}
		require.ErrorIs(t, context.Cause(lockCtx), ErrTargetAnonymizing)
		require.ErrorIs(t, release(), ErrTargetAnonymizing)
	})

	t.Run("does not take the lock on a target database that does not exist", func(t *testing.T) {
		missingURL, err := url.Parse(targetURL)
		require.NoError(t, err)
		missingURL.Path = "/does_not_exist"
		missingConfig := &Config{Processor: ProcessorConfig{
			Postgres: &PostgresProcessorConfig{BatchWriter: pgwriter.Config{URL: missingURL.String()}},
		}}
		_, release, err := holdTargetWriteLock(ctx, loglib.NewNoopLogger(), missingConfig)
		require.NoError(t, err)
		require.NoError(t, release())
	})
}
