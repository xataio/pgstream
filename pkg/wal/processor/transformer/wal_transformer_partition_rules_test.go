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

func TestWithPartitionRules_nestedPartitions(t *testing.T) {
	t.Parallel()

	st := func(table string) pglib.SchemaTable { return pglib.SchemaTable{Schema: "public", Table: table} }
	rootRule := map[string]TransformerRules{"email": {Name: "root"}}
	midRule := map[string]TransformerRules{"email": {Name: "mid"}}
	leafRule := map[string]TransformerRules{"email": {Name: "leaf"}}

	// root has the partitions mid (partitioned) and direct, and mid has the
	// partitions mid_a and mid_b
	partitions := map[pglib.SchemaTable][]pglib.SchemaTable{
		st("root"): {st("direct"), st("mid"), st("mid_a"), st("mid_b")},
		st("mid"):  {st("mid_a"), st("mid_b")},
	}
	root := TableRules{Schema: "public", Table: "root", ColumnRules: rootRule}
	mid := TableRules{Schema: "public", Table: "mid", ColumnRules: midRule}
	midA := TableRules{Schema: "public", Table: "mid_a", ColumnRules: leafRule}

	tests := []struct {
		name  string
		rules []TableRules
		want  map[string]map[string]TransformerRules
	}{
		{
			name:  "the nearest ancestor wins, root listed first",
			rules: []TableRules{root, mid},
			want: map[string]map[string]TransformerRules{
				"direct": rootRule, "mid_a": midRule, "mid_b": midRule,
			},
		},
		{
			name:  "the nearest ancestor wins, mid listed first",
			rules: []TableRules{mid, root},
			want: map[string]map[string]TransformerRules{
				"direct": rootRule, "mid_a": midRule, "mid_b": midRule,
			},
		},
		{
			name:  "a partition with rules of its own wins, in any order",
			rules: []TableRules{midA, mid, root},
			want: map[string]map[string]TransformerRules{
				"direct": rootRule, "mid_b": midRule,
			},
		},
		{
			name:  "a partitioned partition without rules gets the rules of the root",
			rules: []TableRules{root},
			want: map[string]map[string]TransformerRules{
				"direct": rootRule, "mid": rootRule, "mid_a": rootRule, "mid_b": rootRule,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := withPartitionRules(Rules{Transformers: tc.rules}, partitions)
			gotRules := map[string]map[string]TransformerRules{}
			for _, table := range got.Transformers[len(tc.rules):] {
				_, duplicated := gotRules[table.Table]
				require.False(t, duplicated, "table %s has more than one set of rules", table.Table)
				gotRules[table.Table] = table.ColumnRules
			}
			require.Equal(t, tc.want, gotRules)
			// the rules that were configured are kept as they are
			require.Equal(t, tc.rules, got.Transformers[:len(tc.rules)])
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
