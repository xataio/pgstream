// SPDX-License-Identifier: Apache-2.0

package tablefinder

import (
	"context"
	"errors"
	"slices"

	pglib "github.com/xataio/pgstream/internal/postgres"
	pglibinstrumentation "github.com/xataio/pgstream/internal/postgres/instrumentation"
	"github.com/xataio/pgstream/pkg/otel"
	"github.com/xataio/pgstream/pkg/snapshot"
	"github.com/xataio/pgstream/pkg/snapshot/generator"
)

// SnapshotPartitionExpander is a decorator around a snapshot generator that
// adds the partitions of the partitioned tables named in the snapshot request.
// A partitioned table has no rows of its own, they are stored in its leaf
// partitions, and the schema of its partitions is not part of the schema of the
// parent. A request for a partitioned table must then cover all of its
// partitions, whichever schema they are in, in the tables to snapshot, the
// schema only tables and the excluded tables.
//
// It must wrap the generators that read the request tables, the schema
// snapshot included, since all of them need the partitions in the request.
type SnapshotPartitionExpander struct {
	wrapped              generator.SnapshotGenerator
	conn                 pglib.Querier
	partitionDiscoveryFn partitionDiscoveryFn
}

type partitionDiscoveryFn func(ctx context.Context, conn pglib.Querier, tables []pglib.SchemaTable) (map[pglib.SchemaTable][]pglib.SchemaTable, error)

type PartitionExpanderOption func(*SnapshotPartitionExpander)

// NewSnapshotPartitionExpander returns the generator on input wrapped with a
// partition expander.
func NewSnapshotPartitionExpander(ctx context.Context, pgurl string, generator generator.SnapshotGenerator, opts ...PartitionExpanderOption) (*SnapshotPartitionExpander, error) {
	conn, err := pglib.NewConnPool(ctx, pgurl)
	if err != nil {
		return nil, err
	}

	e := &SnapshotPartitionExpander{
		wrapped:              generator,
		conn:                 conn,
		partitionDiscoveryFn: pglib.DiscoverPartitions,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e, nil
}

func WithPartitionExpanderInstrumentation(i *otel.Instrumentation) PartitionExpanderOption {
	return func(e *SnapshotPartitionExpander) {
		var err error
		e.conn, err = pglibinstrumentation.NewQuerier(e.conn, i)
		if err != nil {
			panic(err)
		}
	}
}

func (e *SnapshotPartitionExpander) CreateSnapshot(ctx context.Context, ss *snapshot.Snapshot) error {
	listed := listedTables(ss.SchemaTables, ss.SchemaOnlyTables, ss.SchemaExcludedTables)
	if len(listed) == 0 {
		return e.wrapped.CreateSnapshot(ctx, ss)
	}

	partitions, err := e.partitionDiscoveryFn(ctx, e.conn, listed)
	if err != nil {
		return err
	}
	if len(partitions) == 0 {
		return e.wrapped.CreateSnapshot(ctx, ss)
	}

	// the request is copied, so the caller keeps the tables it asked for
	expanded := *ss
	expanded.SchemaExcludedTables = addPartitions(ss.SchemaExcludedTables, partitions, nil)
	expanded.SchemaOnlyTables = addPartitions(ss.SchemaOnlyTables, partitions, nil)
	expanded.SchemaTables = addPartitions(ss.SchemaTables, partitions, dataPartitionFilter(ss, expanded.SchemaExcludedTables, expanded.SchemaOnlyTables))
	return e.wrapped.CreateSnapshot(ctx, &expanded)
}

// partitionFilter reports whether the partition of a listed table is added to
// the tables of a request.
type partitionFilter func(parent, partition pglib.SchemaTable) bool

// dataPartitionFilter keeps the partitions of a listed table out of the data
// snapshot when the request asks for the opposite. The excluded tables and the
// schema only tables on input have the partitions of their partitioned tables
// already, so a partition is out when it is excluded, or schema only on its own
// or through a partitioned table between it and the listed table. A partition
// listed by the request itself is not affected. A schema only entry that holds
// the listed table too does not affect its partitions, since the table is
// explicitly listed for its data.
func dataPartitionFilter(ss *snapshot.Snapshot, expandedExcluded, expandedSchemaOnly map[string][]string) partitionFilter {
	excluded := unquotedSchemaTableMap(expandedExcluded)
	partitionSchemaOnly := unquotedSchemaTableMap(expandedSchemaOnly)
	parentSchemaOnly := unquotedSchemaTableMap(ss.SchemaOnlyTables)
	return func(parent, partition pglib.SchemaTable) bool {
		if excluded.ContainsSchemaTable(partition.Schema, partition.Table) {
			return false
		}
		return !partitionSchemaOnly.ContainsSchemaTable(partition.Schema, partition.Table) ||
			parentSchemaOnly.ContainsSchemaTable(parent.Schema, parent.Table)
	}
}

// unquotedSchemaTableMap returns the tables with their names unquoted, as they
// are in the system catalogs.
func unquotedSchemaTableMap(schemaTables map[string][]string) pglib.SchemaTableMap {
	tables := make(pglib.SchemaTableMap, len(schemaTables))
	for schema, names := range schemaTables {
		schema = pglib.UnquoteIdentifier(schema)
		if _, found := tables[schema]; !found {
			tables[schema] = make(map[string]struct{}, len(names))
		}
		for _, name := range names {
			tables[schema][pglib.UnquoteIdentifier(name)] = struct{}{}
		}
	}
	return tables
}

func (e *SnapshotPartitionExpander) Close() error {
	return errors.Join(e.wrapped.Close(), e.conn.Close(context.Background()))
}

// listedTables returns the tables named in the schema tables, without
// wildcards, with the names unquoted as they are in the system catalogs.
func listedTables(schemaTables ...map[string][]string) []pglib.SchemaTable {
	listed := []pglib.SchemaTable{}
	for _, tables := range schemaTables {
		for schema, names := range tables {
			if schema == wildcard {
				continue
			}
			for _, name := range names {
				if name == wildcard {
					continue
				}
				table := pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(name)}
				if !slices.Contains(listed, table) {
					listed = append(listed, table)
				}
			}
		}
	}
	return listed
}

// addPartitions returns a copy of the schema tables with the partitions of the
// partitioned tables in it, for the partitions that pass the filter. A
// partition is added under its own schema, and only when the schema tables do
// not have it already, so a partition named together with its parent is only
// there once. The partitions of a schema that is listed with the wildcard table
// are already part of it.
func addPartitions(schemaTables map[string][]string, partitions map[pglib.SchemaTable][]pglib.SchemaTable, filter partitionFilter) map[string][]string {
	if len(schemaTables) == 0 {
		return schemaTables
	}

	expanded := make(map[string][]string, len(schemaTables))
	schemaKeys := make(map[string]string, len(schemaTables))
	for schema, tables := range schemaTables {
		expanded[schema] = slices.Clone(tables)
		schemaKeys[pglib.UnquoteIdentifier(schema)] = schema
	}

	add := func(parent, partition pglib.SchemaTable) {
		if filter != nil && !filter(parent, partition) {
			return
		}
		key, found := schemaKeys[partition.Schema]
		if !found {
			key = partition.Schema
			schemaKeys[partition.Schema] = key
		}
		tables := expanded[key]
		if slices.Contains(tables, wildcard) || slices.ContainsFunc(tables, func(table string) bool {
			return pglib.UnquoteIdentifier(table) == partition.Table
		}) {
			return
		}
		expanded[key] = append(tables, partition.Table)
	}

	for schema, tables := range schemaTables {
		if schema == wildcard {
			continue
		}
		for _, table := range tables {
			if table == wildcard {
				continue
			}
			parent := pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(table)}
			for _, partition := range partitions[parent] {
				add(parent, partition)
			}
		}
	}

	return expanded
}
