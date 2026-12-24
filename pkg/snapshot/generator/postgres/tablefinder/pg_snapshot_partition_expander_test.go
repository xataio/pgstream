// SPDX-License-Identifier: Apache-2.0

package tablefinder

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
	pgmocks "github.com/xataio/pgstream/internal/postgres/mocks"
	"github.com/xataio/pgstream/pkg/snapshot"
	"github.com/xataio/pgstream/pkg/snapshot/generator/mocks"
)

func TestSnapshotPartitionExpander_CreateSnapshot(t *testing.T) {
	t.Parallel()

	st := func(schema, table string) pglib.SchemaTable {
		return pglib.SchemaTable{Schema: schema, Table: table}
	}
	// ev is partitioned by range, with an intermediate level on ev_2024 and
	// a partition that lives in the arch schema
	evPartitions := map[pglib.SchemaTable][]pglib.SchemaTable{
		st("public", "ev"): {
			st("arch", "ev_old"),
			st("public", "ev_2024"),
			st("public", "ev_2024_h0"),
			st("public", "ev_2024_h1"),
			st("public", "ev_2025"),
		},
		st("public", "Ev"):      {st("public", "Ev_A")},
		st("public", "ev_2024"): {st("public", "ev_2024_h0"), st("public", "ev_2024_h1")},
	}
	errTest := errors.New("oh noes")

	tests := []struct {
		name       string
		snapshot   *snapshot.Snapshot
		partitions map[pglib.SchemaTable][]pglib.SchemaTable
		discoverFn partitionDiscoveryFn

		wantListed   []pglib.SchemaTable
		wantSnapshot *snapshot.Snapshot
		wantErr      error
	}{
		{
			name: "partitions are added under their own schema",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev", "plain"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("public", "plain")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{
					"public": {"ev", "plain", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"},
					"arch":   {"ev_old"},
				},
			},
		},
		{
			name: "a partition listed with its parent is only listed once",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev_2025", "ev"}, "arch": {"ev_old"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev_2025"), st("public", "ev"), st("arch", "ev_old")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{
					"public": {"ev_2025", "ev", "ev_2024", "ev_2024_h0", "ev_2024_h1"},
					"arch":   {"ev_old"},
				},
			},
		},
		{
			name: "the partitions of an excluded parent are excluded and not snapshotted",
			snapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{"public": {"ev", "plain"}},
				SchemaExcludedTables: map[string][]string{"public": {"ev"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("public", "plain")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev", "plain"}},
				SchemaExcludedTables: map[string][]string{
					"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"},
					"arch":   {"ev_old"},
				},
			},
		},
		{
			name: "the partitions of a schema only parent are schema only",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"plain"}},
				SchemaOnlyTables: map[string][]string{"public": {"ev"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "plain"), st("public", "ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"plain"}},
				SchemaOnlyTables: map[string][]string{
					"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"},
					"arch":   {"ev_old"},
				},
			},
		},
		{
			name: "a schema with the wildcard table already has its partitions",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev", wildcard}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev", wildcard}, "arch": {"ev_old"}},
			},
		},
		{
			name: "wildcard schema and wildcard tables are not looked up",
			snapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{wildcard: {wildcard}},
				SchemaExcludedTables: map[string][]string{"public": {wildcard}},
			},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{wildcard: {wildcard}},
				SchemaExcludedTables: map[string][]string{"public": {wildcard}},
			},
		},
		{
			name: "tables without partitions are left as they are",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"plain", "missing"}},
			},

			wantListed: []pglib.SchemaTable{st("public", "plain"), st("public", "missing")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"plain", "missing"}},
			},
		},
		{
			name: "quoted names are matched and keep their schema key",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{`"public"`: {`"Ev"`}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "Ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{`"public"`: {`"Ev"`, "Ev_A"}},
			},
		},
		{
			name: "a quoted partition is not added twice",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"Ev", `"Ev_A"`}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "Ev"), st("public", "Ev_A")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"Ev", `"Ev_A"`}},
			},
		},
		{
			name: "an excluded partition is not added, by exact quoted name",
			snapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{"public": {"ev"}},
				SchemaExcludedTables: map[string][]string{`"public"`: {`"ev_2025"`}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("public", "ev_2025")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{
					"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1"},
					"arch":   {"ev_old"},
				},
				SchemaExcludedTables: map[string][]string{`"public"`: {`"ev_2025"`}},
			},
		},
		{
			name: "an excluded partition is not added, by wildcard table",
			snapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{"public": {"ev"}},
				SchemaExcludedTables: map[string][]string{"arch": {wildcard}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:         map[string][]string{"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"}},
				SchemaExcludedTables: map[string][]string{"arch": {wildcard}},
			},
		},
		{
			name: "a partition that is schema only on its own is not added, by exact name",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev"}},
				SchemaOnlyTables: map[string][]string{"arch": {"ev_old"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("arch", "ev_old")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"}},
				SchemaOnlyTables: map[string][]string{"arch": {"ev_old"}},
			},
		},
		{
			name: "a partition that is schema only on its own is not added, by wildcard table",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev"}},
				SchemaOnlyTables: map[string][]string{`"arch"`: {wildcard}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"}},
				SchemaOnlyTables: map[string][]string{`"arch"`: {wildcard}},
			},
		},
		{
			name: "a partition that is schema only on its own is not added, by wildcard schema",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev_2025"}},
				SchemaOnlyTables: map[string][]string{wildcard: {wildcard}},
			},
			partitions: map[pglib.SchemaTable][]pglib.SchemaTable{
				st("public", "ev_2025"): {st("public", "ev_2025_h0")},
			},

			wantListed: []pglib.SchemaTable{st("public", "ev_2025")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev_2025", "ev_2025_h0"}},
				SchemaOnlyTables: map[string][]string{wildcard: {wildcard}},
			},
		},
		{
			name: "a schema only partition listed by the request is kept",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev"}, "arch": {"ev_old"}},
				SchemaOnlyTables: map[string][]string{"arch": {wildcard}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("arch", "ev_old")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"}, "arch": {"ev_old"}},
				SchemaOnlyTables: map[string][]string{"arch": {wildcard}},
			},
		},
		{
			name: "a parent that is schema only and listed keeps its partitions",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev"}},
				SchemaOnlyTables: map[string][]string{"public": {wildcard}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev", "ev_2024", "ev_2024_h0", "ev_2024_h1", "ev_2025"}, "arch": {"ev_old"}},
				SchemaOnlyTables: map[string][]string{"public": {wildcard}},
			},
		},
		{
			name: "the partitions of a schema only partitioned table below a listed table are not added",
			snapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev"}},
				SchemaOnlyTables: map[string][]string{"public": {"ev_2024"}},
			},
			partitions: evPartitions,

			wantListed: []pglib.SchemaTable{st("public", "ev"), st("public", "ev_2024")},
			wantSnapshot: &snapshot.Snapshot{
				SchemaTables:     map[string][]string{"public": {"ev", "ev_2025"}, "arch": {"ev_old"}},
				SchemaOnlyTables: map[string][]string{"public": {"ev_2024", "ev_2024_h0", "ev_2024_h1"}},
			},
		},
		{
			name: "no tables listed",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{},
			},
			discoverFn: func(context.Context, pglib.Querier, []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error) {
				return nil, errors.New("must not discover partitions without tables")
			},

			wantSnapshot: &snapshot.Snapshot{SchemaTables: map[string][]string{}},
		},
		{
			name: "error - discovering the partitions",
			snapshot: &snapshot.Snapshot{
				SchemaTables: map[string][]string{"public": {"ev"}},
			},
			discoverFn: func(context.Context, pglib.Querier, []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error) {
				return nil, errTest
			},

			wantErr: errTest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var gotListed []pglib.SchemaTable
			discoverFn := tc.discoverFn
			if discoverFn == nil {
				discoverFn = func(_ context.Context, _ pglib.Querier, tables []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error) {
					gotListed = tables
					return tc.partitions, nil
				}
			}

			var gotSnapshot *snapshot.Snapshot
			expander := &SnapshotPartitionExpander{
				conn:                 &pgmocks.Querier{},
				partitionDiscoveryFn: discoverFn,
				wrapped: &mocks.Generator{
					CreateSnapshotFn: func(_ context.Context, ss *snapshot.Snapshot) error {
						gotSnapshot = ss
						return nil
					},
				},
			}

			requested := cloneSnapshot(tc.snapshot)
			err := expander.CreateSnapshot(context.Background(), tc.snapshot)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, gotSnapshot)
				return
			}
			require.NoError(t, err)
			if tc.discoverFn == nil {
				require.ElementsMatch(t, tc.wantListed, gotListed)
			}
			require.Equal(t, tc.wantSnapshot, gotSnapshot)
			// the request of the caller is not changed
			require.Equal(t, requested, tc.snapshot)
		})
	}
}

func cloneSnapshot(ss *snapshot.Snapshot) *snapshot.Snapshot {
	clone := func(m map[string][]string) map[string][]string {
		if m == nil {
			return nil
		}
		c := make(map[string][]string, len(m))
		for k, v := range m {
			c[k] = append([]string(nil), v...)
		}
		return c
	}
	return &snapshot.Snapshot{
		SchemaTables:         clone(ss.SchemaTables),
		SchemaExcludedTables: clone(ss.SchemaExcludedTables),
		SchemaOnlyTables:     clone(ss.SchemaOnlyTables),
	}
}
