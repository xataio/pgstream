// SPDX-License-Identifier: Apache-2.0

package anonymize

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	pglib "github.com/xataio/pgstream/internal/postgres"
)

// Config is the configuration of the anonymizer.
type Config struct {
	// TargetURL is the postgres database that holds the rows to anonymize.
	TargetURL string
	// SourceURL is the source postgres database of the replication. It is
	// optional, and only used to make sure the replication is stopped.
	SourceURL string
	// ReplicationSlot is the name of the replication slot on the source. It is
	// only used to make sure the replication is stopped.
	ReplicationSlot string
	// Columns are the columns to anonymize.
	Columns []TableColumns
	// ColumnRules identifies the configured transformation rule of each
	// column, for the tables to anonymize and for all the other tables with
	// rules. It is used to refuse a partitioned table when one of its
	// partitions has a different rule for a column to anonymize. The anonymizer
	// does not read the rules, it only compares them.
	ColumnRules map[pglib.SchemaTable]map[string]string
	// BatchSize is the number of rows read, transformed and written in each
	// transaction. Defaults to 1000.
	BatchSize uint
	// DisableTriggers disables the target triggers while the rows are
	// updated.
	DisableTriggers bool
	// SkipReplicationCheck skips the check that the replication slot is not
	// in use.
	SkipReplicationCheck bool
}

// TableColumns is a table and the columns of the table to anonymize.
type TableColumns struct {
	Schema  string
	Table   string
	Columns []string
}

func (tc TableColumns) schemaTable() pglib.SchemaTable {
	return pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(tc.Schema), Table: pglib.UnquoteIdentifier(tc.Table)}
}

const (
	defaultBatchSize = 1000
	publicSchema     = "public"
)

var errInvalidColumnName = errors.New("invalid column name, expected format: schema.table.column or table.column")

func (c *Config) batchSize() uint {
	if c.BatchSize == 0 {
		return defaultBatchSize
	}
	return c.BatchSize
}

// ParseColumns parses the column names, in the format schema.table.column or
// table.column, and groups them by table. A column without a schema is in the
// public schema. The tables, and the columns of each table, are sorted and
// have no duplicates.
func ParseColumns(names []string) ([]TableColumns, error) {
	if len(names) == 0 {
		return nil, errors.New("no columns to anonymize")
	}

	tableColumns := map[[2]string]map[string]struct{}{}
	for _, name := range names {
		parts := strings.Split(strings.TrimSpace(name), ".")
		switch len(parts) {
		case 2:
			parts = append([]string{publicSchema}, parts...)
		case 3:
		default:
			return nil, fmt.Errorf("%q: %w", name, errInvalidColumnName)
		}
		for _, part := range parts {
			if part == "" || part == "*" {
				return nil, fmt.Errorf("%q: %w", name, errInvalidColumnName)
			}
		}

		key := [2]string{parts[0], parts[1]}
		if _, found := tableColumns[key]; !found {
			tableColumns[key] = map[string]struct{}{}
		}
		tableColumns[key][parts[2]] = struct{}{}
	}

	tables := make([]TableColumns, 0, len(tableColumns))
	for key, columnSet := range tableColumns {
		columns := make([]string, 0, len(columnSet))
		for column := range columnSet {
			columns = append(columns, column)
		}
		sort.Strings(columns)
		tables = append(tables, TableColumns{Schema: key[0], Table: key[1], Columns: columns})
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].Schema != tables[j].Schema {
			return tables[i].Schema < tables[j].Schema
		}
		return tables[i].Table < tables[j].Table
	})
	return tables, nil
}
