// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
	"github.com/xataio/pgstream/internal/testcontainers"
	"github.com/xataio/pgstream/pkg/stream"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

const missingTable = -1

// Test_SnapshotToPostgres_PartitionedTables verifies that a partitioned table
// listed by its parent name is snapshotted with its partitions: the schema of
// every partition is restored and the rows of every partition are copied
// exactly once. In the cases, {p} is replaced by a prefix that is unique to the
// case, since all of them share the source and the target databases.
func Test_SnapshotToPostgres_PartitionedTables(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	var snapshotPGURL string
	pgcleanup, err := testcontainers.SetupPostgresContainer(context.Background(), &snapshotPGURL, testcontainers.Postgres14, "config/postgresql.conf")
	require.NoError(t, err)
	defer pgcleanup()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rangeParent := `
		CREATE TABLE {p}_ev (id bigint, ts date, email text, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
		CREATE TABLE {p}_ev_a PARTITION OF {p}_ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
		CREATE TABLE {p}_ev_b PARTITION OF {p}_ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
		INSERT INTO {p}_ev VALUES (1, '2024-05-01', 'a'), (2, '2024-06-01', 'b'), (3, '2025-05-01', 'c');
	`
	plainTable := `
		CREATE TABLE {p}_plain (id int PRIMARY KEY, email text);
		INSERT INTO {p}_plain VALUES (1, 'p');
	`

	emailRule := func(table, literal string) transformer.TableRules {
		return transformer.TableRules{
			Schema: "public",
			Table:  table,
			ColumnRules: map[string]transformer.TransformerRules{
				"email": {Name: "literal_string", Parameters: map[string]any{"literal": literal}},
			},
		}
	}

	tests := []struct {
		name       string
		setup      string
		tables     []string
		excluded   []string
		schemaOnly []string
		// the transformation rules of the snapshot
		rules func(prefix string) []transformer.TableRules
		// the number of rows expected in each target table, or missingTable
		wantRows map[string]int
		// the value that the email column of every row of a target table must
		// have, since the rules of a partitioned table apply to its partitions
		wantEmail map[string]string
	}{
		{
			name:   "range partitioned parent listed with a plain table",
			setup:  rangeParent + plainTable,
			tables: []string{"{p}_ev", "{p}_plain"},
			wantRows: map[string]int{
				"{p}_ev": 3, "{p}_ev_a": 2, "{p}_ev_b": 1, "{p}_plain": 1,
			},
		},
		{
			name:   "the rules of a partitioned table apply to its partitions",
			setup:  rangeParent,
			tables: []string{"{p}_ev"},
			rules: func(prefix string) []transformer.TableRules {
				return []transformer.TableRules{emailRule(prefix+"_ev", "masked")}
			},
			wantRows:  map[string]int{"{p}_ev": 3, "{p}_ev_a": 2, "{p}_ev_b": 1},
			wantEmail: map[string]string{"{p}_ev": "masked"},
		},
		{
			name:   "a partition keeps the rules of its own",
			setup:  rangeParent,
			tables: []string{"{p}_ev"},
			rules: func(prefix string) []transformer.TableRules {
				return []transformer.TableRules{emailRule(prefix+"_ev", "masked"), emailRule(prefix+"_ev_a", "own")}
			},
			wantRows:  map[string]int{"{p}_ev": 3},
			wantEmail: map[string]string{"{p}_ev_a": "own", "{p}_ev_b": "masked"},
		},
		{
			name: "list partitioned parent only",
			setup: `
				CREATE TABLE {p}_ev (id bigint, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
				CREATE TABLE {p}_ev_eu PARTITION OF {p}_ev FOR VALUES IN ('de', 'fr');
				CREATE TABLE {p}_ev_us PARTITION OF {p}_ev FOR VALUES IN ('us');
				INSERT INTO {p}_ev VALUES (1, 'de'), (2, 'fr'), (3, 'us'), (4, 'us');
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 4, "{p}_ev_eu": 2, "{p}_ev_us": 2},
		},
		{
			name: "hash partitioned parent only",
			setup: `
				CREATE TABLE {p}_ev (id bigint PRIMARY KEY, name text) PARTITION BY HASH (id);
				CREATE TABLE {p}_ev_0 PARTITION OF {p}_ev FOR VALUES WITH (MODULUS 3, REMAINDER 0);
				CREATE TABLE {p}_ev_1 PARTITION OF {p}_ev FOR VALUES WITH (MODULUS 3, REMAINDER 1);
				CREATE TABLE {p}_ev_2 PARTITION OF {p}_ev FOR VALUES WITH (MODULUS 3, REMAINDER 2);
				INSERT INTO {p}_ev SELECT i, 'n' || i FROM generate_series(1, 30) AS i;
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 30},
		},
		{
			name: "multi level partitioning",
			setup: `
				CREATE TABLE {p}_ev (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
				CREATE TABLE {p}_ev_2024 PARTITION OF {p}_ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01') PARTITION BY HASH (id);
				CREATE TABLE {p}_ev_2024_h0 PARTITION OF {p}_ev_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
				CREATE TABLE {p}_ev_2024_h1 PARTITION OF {p}_ev_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 1);
				CREATE TABLE {p}_ev_2025 PARTITION OF {p}_ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
				INSERT INTO {p}_ev SELECT i, '2024-03-01' FROM generate_series(1, 10) AS i;
				INSERT INTO {p}_ev VALUES (100, '2025-03-01');
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 11, "{p}_ev_2024": 10, "{p}_ev_2025": 1},
		},
		{
			name: "partition in another schema",
			setup: `
				CREATE SCHEMA {p}_arch;
				CREATE TABLE {p}_ev (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
				CREATE TABLE {p}_ev_new PARTITION OF {p}_ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
				CREATE TABLE {p}_arch.ev_old PARTITION OF {p}_ev FOR VALUES FROM ('2020-01-01') TO ('2025-01-01');
				INSERT INTO {p}_ev VALUES (1, '2021-01-01'), (2, '2022-01-01'), (3, '2025-05-01');
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 3, "{p}_ev_new": 1, "{p}_arch.ev_old": 2},
		},
		{
			name:     "parent and one of its partitions listed",
			setup:    rangeParent,
			tables:   []string{"{p}_ev", "{p}_ev_a"},
			wantRows: map[string]int{"{p}_ev": 3, "{p}_ev_a": 2, "{p}_ev_b": 1},
		},
		{
			name:     "excluded parent leaves its partitions out",
			setup:    rangeParent + plainTable,
			tables:   []string{"{p}_ev", "{p}_plain"},
			excluded: []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": missingTable, "{p}_ev_a": missingTable, "{p}_plain": 1},
		},
		{
			name: "schema wildcard holds the partitions",
			setup: `
				CREATE SCHEMA {p}_s;
				CREATE TABLE {p}_s.ev (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
				CREATE TABLE {p}_s.ev_a PARTITION OF {p}_s.ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
				CREATE TABLE {p}_s.ev_b PARTITION OF {p}_s.ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
				INSERT INTO {p}_s.ev VALUES (1, '2024-05-01'), (2, '2024-06-01'), (3, '2025-05-01');
			`,
			tables:   []string{"{p}_s.*"},
			wantRows: map[string]int{"{p}_s.ev": 3, "{p}_s.ev_a": 2, "{p}_s.ev_b": 1},
		},
		{
			name: "partitioned table without partitions",
			setup: `
				CREATE TABLE {p}_ev (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 0},
		},
		{
			name: "default partition",
			setup: `
				CREATE TABLE {p}_ev (id bigint, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
				CREATE TABLE {p}_ev_eu PARTITION OF {p}_ev FOR VALUES IN ('de');
				CREATE TABLE {p}_ev_other PARTITION OF {p}_ev DEFAULT;
				INSERT INTO {p}_ev VALUES (1, 'de'), (2, 'br'), (3, 'jp');
			`,
			tables:   []string{"{p}_ev"},
			wantRows: map[string]int{"{p}_ev": 3, "{p}_ev_eu": 1, "{p}_ev_other": 2},
		},
		{
			name:       "schema only parent keeps its partitions without rows",
			setup:      rangeParent + plainTable,
			tables:     []string{"{p}_plain"},
			schemaOnly: []string{"{p}_ev"},
			wantRows:   map[string]int{"{p}_ev": 0, "{p}_ev_a": 0, "{p}_ev_b": 0, "{p}_plain": 1},
		},
		{
			name: "mixed case names",
			setup: `
				CREATE TABLE "{p}_Ev" (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
				CREATE TABLE "{p}_Ev_A" PARTITION OF "{p}_Ev" FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
				CREATE TABLE "{p}_Ev_B" PARTITION OF "{p}_Ev" FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
				INSERT INTO "{p}_Ev" VALUES (1, '2024-05-01'), (2, '2025-05-01');
			`,
			tables:   []string{`"{p}_Ev"`},
			wantRows: map[string]int{`"{p}_Ev"`: 2, `"{p}_Ev_A"`: 1, `"{p}_Ev_B"`: 1},
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prefix := fmt.Sprintf("pt%d_%d", i, time.Now().UnixNano()%100000)
			sub := func(s string) string { return strings.ReplaceAll(s, "{p}", prefix) }
			subAll := func(values []string) []string {
				out := make([]string, len(values))
				for i, v := range values {
					out[i] = sub(v)
				}
				return out
			}

			execQueryWithURL(t, ctx, snapshotPGURL, sub(tc.setup))

			processorOpts := []option{}
			if tc.rules != nil {
				processorOpts = append(processorOpts, withTransformerRules(tc.rules(prefix)))
			}
			cfg := &stream.Config{
				Listener:  testPostgresListenerCfgWithSnapshot(snapshotPGURL, targetPGURL, subAll(tc.tables)),
				Processor: testPostgresProcessorCfg(processorOpts...),
			}
			cfg.Listener.Postgres.Snapshot.Adapter.ExcludedTables = subAll(tc.excluded)
			cfg.Listener.Postgres.Snapshot.Adapter.SchemaOnlyTables = subAll(tc.schemaOnly)
			require.NoError(t, stream.Snapshot(ctx, testLogger(), cfg, nil))

			targetConn, err := pglib.NewConn(ctx, targetPGURL)
			require.NoError(t, err)
			defer targetConn.Close(ctx)

			for table, want := range tc.wantRows {
				table = sub(table)
				var exists bool
				require.NoError(t, targetConn.QueryRow(ctx, []any{&exists}, "SELECT to_regclass($1) IS NOT NULL", table))
				if want == missingTable {
					require.False(t, exists, "table %s should not exist on the target", table)
					continue
				}
				require.True(t, exists, "table %s should exist on the target", table)

				var got int
				require.NoError(t, targetConn.QueryRow(ctx, []any{&got}, "SELECT count(*) FROM "+table))
				require.Equal(t, want, got, "rows in target table %s", table)
			}

			for table, want := range tc.wantEmail {
				table = sub(table)
				var total, other int
				require.NoError(t, targetConn.QueryRow(ctx, []any{&total}, "SELECT count(*) FROM "+table))
				require.NotZero(t, total, "rows in target table %s", table)
				require.NoError(t, targetConn.QueryRow(ctx, []any{&other}, "SELECT count(*) FROM "+table+" WHERE email IS DISTINCT FROM $1", want))
				require.Zero(t, other, "rows of target table %s without the email %q", table, want)
			}
		})
	}
}
