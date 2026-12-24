// SPDX-License-Identifier: Apache-2.0

package transformer

import (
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

// withPartitionRules adds the rules of the nearest partitioned table that has
// rules to each partition that has none. A partition of a multi level tree
// takes the rules of the closest ancestor with rules, whatever the order of the
// rules.
func withPartitionRules(rules Rules, partitions map[pglib.SchemaTable][]pglib.SchemaTable) Rules {
	if len(partitions) == 0 {
		return rules
	}

	rulesByTable := make(map[pglib.SchemaTable]TableRules, len(rules.Transformers))
	for _, table := range rules.Transformers {
		rulesByTable[ruleSchemaTable(table.Schema, table.Table)] = table
	}

	// the ancestors with rules of each partition, the ancestors of a partition
	// are on a single path of the partition tree
	ancestors := map[pglib.SchemaTable][]pglib.SchemaTable{}
	for parent := range partitions {
		if _, found := rulesByTable[parent]; !found {
			continue
		}
		for _, partition := range partitions[parent] {
			ancestors[partition] = append(ancestors[partition], parent)
		}
	}

	expanded := make([]TableRules, len(rules.Transformers), len(rules.Transformers)+len(ancestors))
	copy(expanded, rules.Transformers)
	for _, table := range rules.Transformers {
		for _, partition := range partitions[ruleSchemaTable(table.Schema, table.Table)] {
			if _, found := rulesByTable[partition]; found {
				continue
			}
			nearest := nearestAncestor(ancestors[partition], partitions)
			if nearest != ruleSchemaTable(table.Schema, table.Table) {
				continue
			}
			expanded = append(expanded, TableRules{
				Schema:         partition.Schema,
				Table:          partition.Table,
				ColumnRules:    maps.Clone(table.ColumnRules),
				ValidationMode: table.ValidationMode,
			})
			// a partition is added once, by its nearest ancestor
			rulesByTable[partition] = expanded[len(expanded)-1]
		}
	}

	rules.Transformers = expanded
	return rules
}

// nearestAncestor returns the closest of the ancestors of a partition: the one
// that is not an ancestor of any other.
func nearestAncestor(ancestors []pglib.SchemaTable, partitions map[pglib.SchemaTable][]pglib.SchemaTable) pglib.SchemaTable {
	for _, candidate := range ancestors {
		isNearest := true
		for _, other := range ancestors {
			if other != candidate && slices.Contains(partitions[candidate], other) {
				isNearest = false
				break
			}
		}
		if isNearest {
			return candidate
		}
	}
	return pglib.SchemaTable{}
}

func ruleSchemaTable(schema, table string) pglib.SchemaTable {
	return pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(table)}
}
