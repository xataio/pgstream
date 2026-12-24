// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	pglib "github.com/xataio/pgstream/internal/postgres"
	"github.com/xataio/pgstream/internal/testcontainers"
	loglib "github.com/xataio/pgstream/pkg/log"
	pgwriter "github.com/xataio/pgstream/pkg/wal/processor/postgres"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

const anonymizePartitionedSchema = `
	CREATE TABLE public.ev (id bigint, ts date, email text, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
	CREATE TABLE public.ev_a PARTITION OF public.ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
	CREATE TABLE public.ev_b PARTITION OF public.ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
	CREATE TABLE public.ev_default PARTITION OF public.ev DEFAULT;

	CREATE TABLE public.ev_multi (id bigint, ts date, email text, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
	CREATE TABLE public.ev_multi_2024 PARTITION OF public.ev_multi FOR VALUES FROM ('2024-01-01') TO ('2025-01-01') PARTITION BY HASH (id);
	CREATE TABLE public.ev_multi_2024_h0 PARTITION OF public.ev_multi_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
	CREATE TABLE public.ev_multi_2024_h1 PARTITION OF public.ev_multi_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 1);

	CREATE TABLE public."Mixed_Ev" (id bigint PRIMARY KEY, email text) PARTITION BY HASH (id);
	CREATE TABLE public."Mixed_Ev_0" PARTITION OF public."Mixed_Ev" FOR VALUES WITH (MODULUS 2, REMAINDER 0);
	CREATE TABLE public."Mixed_Ev_1" PARTITION OF public."Mixed_Ev" FOR VALUES WITH (MODULUS 2, REMAINDER 1);

	CREATE TABLE public.ev_empty (id bigint, ts date, email text, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);

	CREATE TABLE public.inh_parent (id bigint PRIMARY KEY, email text);
	CREATE TABLE public.inh_child () INHERITS (public.inh_parent);
`

func TestAnonymize_PartitionedTables_Integration(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	ctx := context.Background()

	var targetURL string
	cleanup, err := testcontainers.SetupPostgresContainer(ctx, &targetURL, testcontainers.Postgres17)
	require.NoError(t, err)
	defer cleanup()

	targetConn, err := pglib.NewConn(ctx, targetURL)
	require.NoError(t, err)
	defer targetConn.Close(ctx)

	_, err = targetConn.Exec(ctx, anonymizePartitionedSchema)
	require.NoError(t, err)

	const literal = "anonymized"
	literalRule := transformer.TransformerRules{
		Name:       "literal_string",
		Parameters: map[string]any{"literal": literal},
	}
	rulesFor := func(tables ...string) []transformer.TableRules {
		rules := make([]transformer.TableRules, 0, len(tables))
		for _, table := range tables {
			rules = append(rules, transformer.TableRules{
				Schema:      "public",
				Table:       table,
				ColumnRules: map[string]transformer.TransformerRules{"email": literalRule},
			})
		}
		return rules
	}
	config := &Config{
		Processor: ProcessorConfig{
			Postgres: &PostgresProcessorConfig{BatchWriter: pgwriter.Config{URL: targetURL}},
			Transformer: &transformer.Config{
				TransformerRules: rulesFor("ev", "ev_a", "ev_multi", "Mixed_Ev", "ev_empty", "inh_parent"),
			},
		},
	}

	resetTarget := func(t *testing.T) {
		t.Helper()
		_, err := targetConn.Exec(ctx, `
			DROP TABLE IF EXISTS pgstream.anonymize_progress;
			TRUNCATE public.ev, public.ev_multi, public."Mixed_Ev", public.ev_empty, public.inh_parent, public.inh_child;
			INSERT INTO public.ev
				SELECT i, CASE WHEN i % 3 = 0 THEN DATE '2024-03-01' WHEN i % 3 = 1 THEN DATE '2025-03-01' ELSE DATE '2030-01-01' END, 'user' || i || '@example.com'
				FROM generate_series(1, 90) AS i;
			INSERT INTO public.ev_multi
				SELECT i, CASE WHEN i % 2 = 0 THEN DATE '2024-03-01' ELSE DATE '2024-09-01' END, 'user' || i || '@example.com'
				FROM generate_series(1, 20) AS i;
			INSERT INTO public."Mixed_Ev" SELECT i, 'user' || i || '@example.com' FROM generate_series(1, 10) AS i;
			INSERT INTO public.inh_parent VALUES (1, 'parent@example.com');
			INSERT INTO public.inh_child VALUES (2, 'child@example.com');
		`)
		require.NoError(t, err)
	}

	countRows := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var count int
		require.NoError(t, targetConn.QueryRow(ctx, []any{&count}, query, args...))
		return count
	}

	run := func(batchSize uint, columns ...string) error {
		_, err := Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:              columns,
			BatchSize:            batchSize,
			SkipReplicationCheck: true,
		})
		return err
	}

	t.Run("anonymizes the rows of every partition of a partitioned table", func(t *testing.T) {
		resetTarget(t)

		results, err := Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:              []string{"public.ev.email"},
			BatchSize:            25,
			SkipReplicationCheck: true,
		})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, int64(90), results[0].RowsUpdated)

		require.Equal(t, 90, countRows(t, "SELECT count(*) FROM public.ev WHERE email = $1", literal))
		require.Equal(t, 30, countRows(t, "SELECT count(*) FROM public.ev_a WHERE email = $1", literal))
		require.Equal(t, 30, countRows(t, "SELECT count(*) FROM public.ev_b WHERE email = $1", literal))
		require.Equal(t, 30, countRows(t, "SELECT count(*) FROM public.ev_default WHERE email = $1", literal))
		require.Equal(t, 90, countRows(t, `SELECT rows_updated FROM pgstream.anonymize_progress WHERE table_name = 'ev' AND completed_at IS NOT NULL`))

		// a second run does not anonymize the completed column again
		results, err = Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:              []string{"public.ev.email"},
			SkipReplicationCheck: true,
		})
		require.NoError(t, err)
		require.Equal(t, []string{"email"}, results[0].SkippedColumns)
		require.Equal(t, int64(0), results[0].RowsUpdated)
	})

	t.Run("resumes an interrupted run on a partitioned table", func(t *testing.T) {
		resetTarget(t)
		// creates the progress table
		require.NoError(t, run(10, "public.ev_empty.email"))

		// simulate a run that stopped after the row 40: the rows it did are
		// marked, and must not be transformed again
		_, err := targetConn.Exec(ctx, `
			UPDATE public.ev SET email = 'done' WHERE id <= 40;
			INSERT INTO pgstream.anonymize_progress (schema_name, table_name, column_name, last_key, rows_updated)
				VALUES ('public', 'ev', 'email', '{40,2025-03-01}', 40);
		`)
		require.NoError(t, err)

		results, err := Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:              []string{"public.ev.email"},
			BatchSize:            10,
			SkipReplicationCheck: true,
		})
		require.NoError(t, err)
		require.Equal(t, int64(50), results[0].RowsUpdated)
		require.Equal(t, 40, countRows(t, "SELECT count(*) FROM public.ev WHERE email = 'done'"))
		require.Equal(t, 50, countRows(t, "SELECT count(*) FROM public.ev WHERE email = $1", literal))
	})

	t.Run("runs a partitioned table that an earlier version recorded as completed without a row", func(t *testing.T) {
		resetTarget(t)
		// creates the progress table
		require.NoError(t, run(10, "public.ev_empty.email"))
		_, err := targetConn.Exec(ctx, `INSERT INTO pgstream.anonymize_progress (schema_name, table_name, column_name, rows_updated, completed_at)
			VALUES ('public', 'ev', 'email', 0, now())`)
		require.NoError(t, err)

		results, err := Anonymize(ctx, loglib.NewNoopLogger(), config, nil, AnonymizeOptions{
			Columns:              []string{"public.ev.email"},
			BatchSize:            25,
			SkipReplicationCheck: true,
		})
		require.NoError(t, err)
		require.Empty(t, results[0].SkippedColumns)
		require.Equal(t, int64(90), results[0].RowsUpdated)
		require.Equal(t, 90, countRows(t, "SELECT count(*) FROM public.ev WHERE email = $1", literal))
		require.Equal(t, 90, countRows(t, `SELECT rows_updated FROM pgstream.anonymize_progress WHERE table_name = 'ev' AND completed_at IS NOT NULL`))
	})

	t.Run("anonymizes a multi level partitioned table", func(t *testing.T) {
		resetTarget(t)
		require.NoError(t, run(7, "public.ev_multi.email"))
		require.Equal(t, 20, countRows(t, "SELECT count(*) FROM public.ev_multi WHERE email = $1", literal))
		require.Equal(t, 20, countRows(t, "SELECT count(*) FROM public.ev_multi_2024_h0 WHERE email = $1", literal)+countRows(t, "SELECT count(*) FROM public.ev_multi_2024_h1 WHERE email = $1", literal))
	})

	t.Run("anonymizes a partitioned table with a mixed case name", func(t *testing.T) {
		resetTarget(t)
		require.NoError(t, run(4, "public.Mixed_Ev.email"))
		require.Equal(t, 10, countRows(t, `SELECT count(*) FROM public."Mixed_Ev" WHERE email = $1`, literal))
	})

	t.Run("completes a partitioned table without rows", func(t *testing.T) {
		resetTarget(t)
		require.NoError(t, run(10, "public.ev_empty.email"))
		require.Equal(t, 1, countRows(t, `SELECT count(*) FROM pgstream.anonymize_progress WHERE table_name = 'ev_empty' AND completed_at IS NOT NULL`))
	})

	t.Run("anonymizes a partition by its own name", func(t *testing.T) {
		resetTarget(t)
		require.NoError(t, run(10, "public.ev_a.email"))
		require.Equal(t, 30, countRows(t, "SELECT count(*) FROM public.ev_a WHERE email = $1", literal))
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.ev_b WHERE email = $1", literal))
	})

	t.Run("rejects a table listed with one of its partitions", func(t *testing.T) {
		resetTarget(t)
		require.Error(t, run(10, "public.ev.email", "public.ev_a.email"))
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.ev WHERE email = $1", literal))
	})

	t.Run("rejects a partitioned table when a partition has a different rule", func(t *testing.T) {
		resetTarget(t)
		otherRule := transformer.TransformerRules{
			Name:       "literal_string",
			Parameters: map[string]any{"literal": "other"},
		}
		differing := &Config{
			Processor: ProcessorConfig{
				Postgres: config.Processor.Postgres,
				Transformer: &transformer.Config{
					TransformerRules: append(rulesFor("ev"), transformer.TableRules{
						Schema:      "public",
						Table:       "ev_a",
						ColumnRules: map[string]transformer.TransformerRules{"email": otherRule},
					}),
				},
			},
		}
		_, err := Anonymize(ctx, loglib.NewNoopLogger(), differing, nil, AnonymizeOptions{
			Columns:              []string{"public.ev.email"},
			SkipReplicationCheck: true,
		})
		require.ErrorContains(t, err, "different transformation rule")
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.ev WHERE email IN ($1, 'other')", literal))
	})

	multiLevel := func(partitionRules ...transformer.TableRules) *Config {
		return &Config{
			Processor: ProcessorConfig{
				Postgres: config.Processor.Postgres,
				Transformer: &transformer.Config{
					TransformerRules: append(rulesFor("ev_multi"), partitionRules...),
				},
			},
		}
	}
	otherEmailRule := map[string]transformer.TransformerRules{"email": {
		Name:       "literal_string",
		Parameters: map[string]any{"literal": "other"},
	}}
	anonymizeMultiLevel := func(cfg *Config) error {
		_, err := Anonymize(ctx, loglib.NewNoopLogger(), cfg, nil, AnonymizeOptions{
			Columns:              []string{"public.ev_multi.email"},
			SkipReplicationCheck: true,
		})
		return err
	}

	t.Run("rejects a leaf below a mid level partitioned table that has a different rule", func(t *testing.T) {
		resetTarget(t)
		err := anonymizeMultiLevel(multiLevel(transformer.TableRules{Schema: "public", Table: "ev_multi_2024_h0", ColumnRules: otherEmailRule}))
		require.ErrorContains(t, err, "different transformation rule")
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.ev_multi WHERE email IN ($1, 'other')", literal))
	})

	t.Run("rejects the leaves of a mid level partitioned table that has a different rule", func(t *testing.T) {
		resetTarget(t)
		err := anonymizeMultiLevel(multiLevel(transformer.TableRules{Schema: "public", Table: "ev_multi_2024", ColumnRules: otherEmailRule}))
		require.ErrorContains(t, err, "different transformation rule")
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.ev_multi WHERE email IN ($1, 'other')", literal))
	})

	t.Run("accepts a partition whose rules do not define the column", func(t *testing.T) {
		resetTarget(t)
		err := anonymizeMultiLevel(multiLevel(
			transformer.TableRules{Schema: "public", Table: "ev_multi_2024", ColumnRules: map[string]transformer.TransformerRules{"ts": {Name: "noop"}}},
			transformer.TableRules{Schema: "public", Table: "ev_multi_2024_h0", ColumnRules: map[string]transformer.TransformerRules{"id": {Name: "noop"}}},
		))
		require.NoError(t, err)
		require.Equal(t, 20, countRows(t, "SELECT count(*) FROM public.ev_multi WHERE email = $1", literal))
	})

	t.Run("leaves the inheritance children of an ordinary table alone", func(t *testing.T) {
		resetTarget(t)
		require.NoError(t, run(10, "public.inh_parent.email"))
		require.Equal(t, 1, countRows(t, "SELECT count(*) FROM ONLY public.inh_parent WHERE email = $1", literal))
		require.Equal(t, 0, countRows(t, "SELECT count(*) FROM public.inh_child WHERE email = $1", literal))
	})
}
