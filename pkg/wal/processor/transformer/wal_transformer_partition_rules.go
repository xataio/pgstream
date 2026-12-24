// SPDX-License-Identifier: Apache-2.0

package transformer

import (
	"context"
	"maps"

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

func withPartitionRules(rules Rules, partitions map[pglib.SchemaTable][]pglib.SchemaTable) Rules {
	if len(partitions) == 0 {
		return rules
	}

	hasRules := make(map[pglib.SchemaTable]struct{}, len(rules.Transformers))
	for _, table := range rules.Transformers {
		hasRules[ruleSchemaTable(table.Schema, table.Table)] = struct{}{}
	}

	expanded := make([]TableRules, len(rules.Transformers), len(rules.Transformers)+len(partitions))
	copy(expanded, rules.Transformers)
	for _, table := range rules.Transformers {
		for _, partition := range partitions[ruleSchemaTable(table.Schema, table.Table)] {
			if _, found := hasRules[partition]; found {
				continue
			}
			hasRules[partition] = struct{}{}
			expanded = append(expanded, TableRules{
				Schema:         partition.Schema,
				Table:          partition.Table,
				ColumnRules:    maps.Clone(table.ColumnRules),
				ValidationMode: table.ValidationMode,
			})
		}
	}

	rules.Transformers = expanded
	return rules
}

func ruleSchemaTable(schema, table string) pglib.SchemaTable {
	return pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(table)}
}
