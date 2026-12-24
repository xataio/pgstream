// SPDX-License-Identifier: Apache-2.0

package transformer

import (
	"context"
	"errors"
	"maps"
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
			name: "a partition with rules of its own keeps them and gets the other columns",
			rules: Rules{Transformers: []TableRules{
				{Schema: "public", Table: "ev", ColumnRules: emailRule},
				{Schema: "public", Table: "ev_2024", ColumnRules: nameRule},
			}},
			want: []TableRules{
				{Schema: "public", Table: "ev", ColumnRules: emailRule},
				{Schema: "public", Table: "ev_2024", ColumnRules: map[string]TransformerRules{"name": {Name: "literal_string"}, "email": {Name: "literal_string"}}},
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
	rule := func(name string) TransformerRules { return TransformerRules{Name: name} }
	cols := func(kv ...any) map[string]TransformerRules {
		out := map[string]TransformerRules{}
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = rule(kv[i+1].(string))
		}
		return out
	}

	// root has the partitions mid (partitioned) and direct, and mid has the
	// partitions mid_a and mid_b
	partitions := map[pglib.SchemaTable][]pglib.SchemaTable{
		st("root"): {st("direct"), st("mid"), st("mid_a"), st("mid_b")},
		st("mid"):  {st("mid_a"), st("mid_b")},
	}
	root := TableRules{Schema: "public", Table: "root", ColumnRules: cols("email", "root", "phone", "root")}
	mid := TableRules{Schema: "public", Table: "mid", ColumnRules: cols("email", "mid")}
	midA := TableRules{Schema: "public", Table: "mid_a", ColumnRules: cols("email", "leaf")}
	midAName := TableRules{Schema: "public", Table: "mid_a", ColumnRules: cols("name", "leaf")}

	tests := []struct {
		name  string
		rules []TableRules
		want  map[string]map[string]TransformerRules
	}{
		{
			name:  "the nearest rule wins per column and the root fills the other columns, root listed first",
			rules: []TableRules{root, mid},
			want: map[string]map[string]TransformerRules{
				"root":   root.ColumnRules,
				"mid":    cols("email", "mid", "phone", "root"),
				"direct": root.ColumnRules,
				"mid_a":  cols("email", "mid", "phone", "root"),
				"mid_b":  cols("email", "mid", "phone", "root"),
			},
		},
		{
			name:  "the nearest rule wins per column and the root fills the other columns, mid listed first",
			rules: []TableRules{mid, root},
			want: map[string]map[string]TransformerRules{
				"root":   root.ColumnRules,
				"mid":    cols("email", "mid", "phone", "root"),
				"direct": root.ColumnRules,
				"mid_a":  cols("email", "mid", "phone", "root"),
				"mid_b":  cols("email", "mid", "phone", "root"),
			},
		},
		{
			name:  "a partition rule wins per column and keeps the columns of the ancestors",
			rules: []TableRules{midA, mid, root},
			want: map[string]map[string]TransformerRules{
				"root":   root.ColumnRules,
				"mid":    cols("email", "mid", "phone", "root"),
				"direct": root.ColumnRules,
				"mid_a":  cols("email", "leaf", "phone", "root"),
				"mid_b":  cols("email", "mid", "phone", "root"),
			},
		},
		{
			name:  "a partition rule for another column gets the columns of the ancestors too",
			rules: []TableRules{midAName, root, mid},
			want: map[string]map[string]TransformerRules{
				"root":   root.ColumnRules,
				"mid":    cols("email", "mid", "phone", "root"),
				"direct": root.ColumnRules,
				"mid_a":  cols("name", "leaf", "email", "mid", "phone", "root"),
				"mid_b":  cols("email", "mid", "phone", "root"),
			},
		},
		{
			name:  "a partitioned partition without rules gets the rules of the root",
			rules: []TableRules{root},
			want: map[string]map[string]TransformerRules{
				"root":   root.ColumnRules,
				"direct": root.ColumnRules,
				"mid":    root.ColumnRules,
				"mid_a":  root.ColumnRules,
				"mid_b":  root.ColumnRules,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			before := make([]TableRules, len(tc.rules))
			for i, table := range tc.rules {
				before[i] = TableRules{Schema: table.Schema, Table: table.Table, ColumnRules: maps.Clone(table.ColumnRules)}
			}

			got := withPartitionRules(Rules{Transformers: tc.rules}, partitions)
			gotRules := map[string]map[string]TransformerRules{}
			for _, table := range got.Transformers {
				_, duplicated := gotRules[table.Table]
				require.False(t, duplicated, "table %s has more than one set of rules", table.Table)
				gotRules[table.Table] = table.ColumnRules
			}
			require.Equal(t, tc.want, gotRules)
			// the rules that were passed in are not changed
			for i, table := range tc.rules {
				require.Equal(t, before[i].ColumnRules, table.ColumnRules)
			}
		})
	}
}

func TestWithPartitionRules_defaultSchema(t *testing.T) {
	t.Parallel()

	partitions := map[pglib.SchemaTable][]pglib.SchemaTable{
		{Schema: "public", Table: "ev"}: {{Schema: "public", Table: "ev_a"}},
	}
	rules := Rules{Transformers: []TableRules{{Table: "ev", ColumnRules: map[string]TransformerRules{"email": {Name: "literal_string"}}}}}

	got := withPartitionRules(rules, partitions)
	require.Len(t, got.Transformers, 2)
	require.Equal(t, "ev_a", got.Transformers[1].Table)
	require.Contains(t, got.Transformers[1].ColumnRules, "email")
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
