// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"fmt"
	"slices"
)

// SchemaTable is a table name qualified with its schema. Both names are the
// unquoted names stored in the system catalogs.
type SchemaTable struct {
	Schema string
	Table  string
}

// DiscoverPartitionsQuery returns the partitions of the partitioned tables on
// input, at every level of the partition tree. A partition can be in a
// different schema than the partitioned table it belongs to.
const DiscoverPartitionsQuery = `SELECT pn.nspname, pc.relname, cn.nspname, cc.relname
	FROM unnest($1::text[], $2::text[]) AS req(schema_name, table_name)
	JOIN pg_catalog.pg_namespace pn ON pn.nspname = req.schema_name
	JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = req.table_name AND pc.relkind = 'p'
	CROSS JOIN LATERAL pg_catalog.pg_partition_tree(pc.oid) AS pt
	JOIN pg_catalog.pg_class cc ON cc.oid = pt.relid
	JOIN pg_catalog.pg_namespace cn ON cn.oid = cc.relnamespace
	WHERE pt.level > 0
	ORDER BY pn.nspname, pc.relname, cn.nspname, cc.relname`

// DiscoverPartitions returns the partitions of each of the partitioned tables
// on input. A partitioned table has no rows of its own: its rows are stored in
// its leaf partitions. The partitions of every level are returned, since the
// intermediate partitioned tables are part of the schema of a multi level
// partitioned table. Tables that are not partitioned tables, or that do not
// exist, have no entry in the result.
func DiscoverPartitions(ctx context.Context, conn Querier, tables []SchemaTable) (map[SchemaTable][]SchemaTable, error) {
	schemas := make([]string, len(tables))
	names := make([]string, len(tables))
	for i, table := range tables {
		schemas[i] = table.Schema
		names[i] = table.Table
	}

	rows, err := conn.Query(ctx, DiscoverPartitionsQuery, schemas, names)
	if err != nil {
		return nil, fmt.Errorf("discovering table partitions: %w", err)
	}
	defer rows.Close()

	partitions := map[SchemaTable][]SchemaTable{}
	for rows.Next() {
		var parent, partition SchemaTable
		if err := rows.Scan(&parent.Schema, &parent.Table, &partition.Schema, &partition.Table); err != nil {
			return nil, fmt.Errorf("scanning table partition: %w", err)
		}
		partitions[parent] = append(partitions[parent], partition)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("discovering table partitions: %w", err)
	}

	return partitions, nil
}

// SortNearestFirst sorts the ancestors of a partition, the partitioned tables
// that hold it, from the closest to the partition to the farthest. The
// partitions map holds the descendants of each partitioned table, as returned by
// DiscoverPartitions. The ancestors of a partition are on a single path of the
// partition tree, so a table is farther than another when it holds it.
func SortNearestFirst(ancestors []SchemaTable, partitions map[SchemaTable][]SchemaTable) {
	slices.SortFunc(ancestors, func(a, b SchemaTable) int {
		switch {
		case slices.Contains(partitions[b], a):
			return -1
		case slices.Contains(partitions[a], b):
			return 1
		default:
			return 0
		}
	})
}
