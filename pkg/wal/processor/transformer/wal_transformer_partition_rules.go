// SPDX-License-Identifier: Apache-2.0

package transformer

import (
	"cmp"
	"context"
	"maps"
	"slices"

	pglib "github.com/xataio/pgstream/internal/postgres"
)

type partitionDiscoveryFn func(ctx context.Context, conn pglib.Querier, tables []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error)

// addPartitionRules returns the rules with the rules of each partitioned table
// copied to its partitions. The rows of a partitioned table are written, and
// replicated, under the name of the partition they are stored in, so a rule
// that names the partitioned table would not apply to any row. A partition
// that has rules of its own keeps them.
func (v *PostgresTransformerParser) addPartitionRules(ctx context.Context, rules Rules) (Rules, error) {
	if v.discoverPartitions == nil || len(rules.Transformers) == 0 {
		return rules, nil
	}

	tables := make([]pglib.SchemaTable, len(rules.Transformers))
	for i, table := range rules.Transformers {
		tables[i] = ruleSchemaTable(table.Schema, table.Table)
	}
	partitions, err := v.discoverPartitions(ctx, v.conn, tables)
	if err != nil {
		return Rules{}, err
	}

	return withPartitionRules(rules, partitions), nil
}

// withPartitionRules merges the rules of the partitioned tables into their
// partitions, column by column. For each column the rule of the partition wins,
// then the rule of its nearest ancestor that has one, and so on up to the
// root, whatever the order of the rules. A partition keeps its own rules, and
// gets the columns that only its ancestors define.
func withPartitionRules(rules Rules, partitions map[pglib.SchemaTable][]pglib.SchemaTable) Rules {
	if len(partitions) == 0 {
		return rules
	}

	rulesByTable := make(map[pglib.SchemaTable]TableRules, len(rules.Transformers))
	for _, table := range rules.Transformers {
		rulesByTable[ruleSchemaTable(table.Schema, table.Table)] = table
	}

	// the ancestors with rules of each partition
	ancestors := map[pglib.SchemaTable][]pglib.SchemaTable{}
	for parent, descendants := range partitions {
		if _, found := rulesByTable[parent]; !found {
			continue
		}
		for _, partition := range descendants {
			ancestors[partition] = append(ancestors[partition], parent)
		}
	}
	merged := slices.SortedFunc(maps.Keys(ancestors), func(a, b pglib.SchemaTable) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Table, b.Table))
	})

	expanded := slices.Clone(rules.Transformers)
	index := make(map[pglib.SchemaTable]int, len(expanded))
	for i, table := range expanded {
		index[ruleSchemaTable(table.Schema, table.Table)] = i
	}

	for _, partition := range merged {
		path := ancestors[partition]
		pglib.SortNearestFirst(path, partitions)

		i, own := index[partition]
		var result TableRules
		if own {
			result = expanded[i]
		} else {
			result = TableRules{
				Schema:         partition.Schema,
				Table:          partition.Table,
				ValidationMode: rulesByTable[path[0]].ValidationMode,
			}
		}
		result.ColumnRules = maps.Clone(result.ColumnRules)
		if result.ColumnRules == nil {
			result.ColumnRules = map[string]TransformerRules{}
		}
		for _, ancestor := range path {
			for column, rule := range rulesByTable[ancestor].ColumnRules {
				if _, found := result.ColumnRules[column]; !found {
					result.ColumnRules[column] = rule
				}
			}
		}

		if own {
			expanded[i] = result
			continue
		}
		index[partition] = len(expanded)
		expanded = append(expanded, result)
	}

	rules.Transformers = expanded
	return rules
}

func ruleSchemaTable(schema, table string) pglib.SchemaTable {
	// a rule without a schema is a rule for the public schema
	if schema == "" {
		schema = publicSchema
	}
	return pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(table)}
}
