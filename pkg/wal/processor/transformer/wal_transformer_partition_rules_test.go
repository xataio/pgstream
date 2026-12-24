// SPDX-License-Identifier: Apache-2.0

package transformer

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
)

func TestWithPartitionRules(t *testing.T) {
	t.Parallel()

	st := func(schema, table string) pglib.SchemaTable {
		return pglib.SchemaTable{Schema: schema, Table: table}
	}
	emailRule := map[string]TransformerRules{"email": {Name: "literal_string"}}
	nameRule := map[string]TransformerRules{"name": {Name: "literal_string"}}

	partitions := map[pglib.SchemaTable][]pglib.SchemaTable{
		st("public", "ev"): {st("arch", "ev_old"), st("public", "ev_2024"), st("public", "ev_2024_h0")},
		st("public", "Ev"): {st("public", "Ev_A")},
	}

	tests := []struct {
		name  string
		rules Rules
		want  []TableRules
	}{
		{
			name:  "the rules of a partitioned table are copied to every partition",
			rules: Rules{Transformers: []TableRules{{Schema: "public", Table: "ev", ColumnRules: emailRule, ValidationMode: "strict"}}},
			want: []TableRules{
				{Schema: "public", Table: "ev", ColumnRules: emailRule, ValidationMode: "strict"},
				{Schema: "arch", Table: "ev_old", ColumnRules: emailRule, ValidationMode: "strict"},
				{Schema: "public", Table: "ev_2024", ColumnRules: emailRule, ValidationMode: "strict"},
				{Schema: "public", Table: "ev_2024_h0", ColumnRules: emailRule, ValidationMode: "strict"},
			},
		},
		{
			name: "a partition with rules of its own keeps them",
			rules: Rules{Transformers: []TableRules{
				{Schema: "public", Table: "ev", ColumnRules: emailRule},
				{Schema: "public", Table: "ev_2024", ColumnRules: nameRule},
			}},
			want: []TableRules{
				{Schema: "public", Table: "ev", ColumnRules: emailRule},
				{Schema: "public", Table: "ev_2024", ColumnRules: nameRule},
				{Schema: "arch", Table: "ev_old", ColumnRules: emailRule},
				{Schema: "public", Table: "ev_2024_h0", ColumnRules: emailRule},
			},
		},
		{
			name:  "quoted names are matched",
			rules: Rules{Transformers: []TableRules{{Schema: `"public"`, Table: `"Ev"`, ColumnRules: emailRule}}},
			want: []TableRules{
				{Schema: `"public"`, Table: `"Ev"`, ColumnRules: emailRule},
				{Schema: "public", Table: "Ev_A", ColumnRules: emailRule},
			},
		},
		{
			name:  "tables that are not partitioned are left as they are",
			rules: Rules{Transformers: []TableRules{{Schema: "public", Table: "plain", ColumnRules: emailRule}}},
			want:  []TableRules{{Schema: "public", Table: "plain", ColumnRules: emailRule}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			input := append([]TableRules(nil), tc.rules.Transformers...)
			got := withPartitionRules(tc.rules, partitions)
			require.Equal(t, tc.want, got.Transformers)
			// the rules on input are not changed
			require.Equal(t, input, tc.rules.Transformers)
		})
	}
}

func TestPostgresTransformerParser_addPartitionRules(t *testing.T) {
	t.Parallel()

	rules := Rules{Transformers: []TableRules{{Schema: "public", Table: "ev"}}}
	errTest := errors.New("oh noes")

	t.Run("no discovery function", func(t *testing.T) {
		t.Parallel()
		parser := &PostgresTransformerParser{}
		got, err := parser.addPartitionRules(context.Background(), rules)
		require.NoError(t, err)
		require.Equal(t, rules, got)
	})

	t.Run("error - discovering the partitions", func(t *testing.T) {
		t.Parallel()
		parser := &PostgresTransformerParser{
			discoverPartitions: func(context.Context, pglib.Querier, []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error) {
				return nil, errTest
			},
		}
		_, err := parser.addPartitionRules(context.Background(), rules)
		require.ErrorIs(t, err, errTest)
	})
}
