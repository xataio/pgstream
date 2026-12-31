// SPDX-License-Identifier: Apache-2.0

package anonymize

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	pglib "github.com/xataio/pgstream/internal/postgres"
	loglib "github.com/xataio/pgstream/pkg/log"
	"github.com/xataio/pgstream/pkg/wal"
	"github.com/xataio/pgstream/pkg/wal/processor"
	pgwriter "github.com/xataio/pgstream/pkg/wal/processor/postgres"
)

// Anonymizer applies transformation rules to the rows that are already in a
// postgres target. It reads the rows from the target, transforms the values of
// the configured columns and writes them back to the target.
//
// The target values must still be the original values. The replication must
// be stopped while the anonymizer runs, and it must start again with the new
// transformation rules only after the anonymizer is done. The anonymizer
// records its progress in the target, in the same transaction as each batch,
// so that a run that stops resumes where it stopped and never transforms a
// value twice.
type Anonymizer struct {
	logger     loglib.Logger
	conn       pglib.Querier
	sourceConn pglib.Querier
	mapper     mapper
	processor  processor.Processor
	sink       *captureSink
	cfg        *Config
	// lock is the target write lock in exclusive mode. No other pgstream
	// process can write to the target while the anonymizer holds it.
	lock targetLock
	// acquireLock takes the target write lock in exclusive mode
	acquireLock func(ctx context.Context, url string) (targetLock, error)
}

type targetLock interface {
	Check(ctx context.Context) error
	Release(ctx context.Context) error
}

// ProcessorWrapper wraps the processor that receives the transformed rows with
// the transformation layer.
type ProcessorWrapper func(processor.Processor) (processor.Processor, error)

type mapper interface {
	TypeForOID(ctx context.Context, oid uint32) (string, error)
}

type Option func(*Anonymizer)

// TableResult is the result of the anonymization of a table.
type TableResult struct {
	Schema         string
	Table          string
	Columns        []string
	SkippedColumns []string
	RowsUpdated    int64
}

var (
	ErrReplicationActive  = errors.New("the replication slot is in use. Stop pgstream before you anonymize existing rows")
	ErrTargetInUse        = errors.New("another pgstream process writes to the target database. Stop pgstream, and any other pgstream anonymize run, before you anonymize existing rows")
	errTargetLockLost     = errors.New("lost the target write lock, so another pgstream process can write to the target. Stop pgstream and run the command again to continue")
	errTableNotFound      = errors.New("table not found in the target database")
	errColumnNotFound     = errors.New("column not found in the target table")
	errNoPrimaryKey       = errors.New("table has no primary key, which is required to anonymize existing rows")
	errPrimaryKeyColumn   = errors.New("primary key columns cannot be anonymized in place")
	errGeneratedColumn    = errors.New("generated columns cannot be anonymized in place")
	errMismatchedProgress = errors.New("the columns are at different points of an interrupted run. Run the interrupted column list again to complete it first")
	errPartitionRule      = errors.New("a partition has a different transformation rule than its partitioned table for a column to anonymize. A partitioned table applies its rule to the rows of all its partitions. Use the same rule, or remove the rule of the partition")
	errPartitionOverlap   = errors.New("a partitioned table and one of its partitions are configured for the same column. Configure the column on the partitioned table only, since the rows of the partition would be anonymized twice")
	errRowDropped         = errors.New("the transformation layer did not return the row")
)

const (
	progressSchema = "pgstream"
	progressTable  = "anonymize_progress"
	keyAliasPrefix = "__pgstream_anonymize_key_"
)

// New returns an anonymizer for the given configuration. The wrap function
// adds the transformation layer that transforms the rows.
func New(ctx context.Context, cfg *Config, wrap ProcessorWrapper, opts ...Option) (*Anonymizer, error) {
	conn, err := pglib.NewConnPool(ctx, cfg.TargetURL, pglib.WithRawJSONDecoding())
	if err != nil {
		return nil, fmt.Errorf("connecting to the target database: %w", err)
	}

	a := &Anonymizer{
		logger: loglib.NewNoopLogger(),
		conn:   conn,
		mapper: pglib.NewMapper(conn),
		sink:   &captureSink{},
		cfg:    cfg,
		acquireLock: func(ctx context.Context, url string) (targetLock, error) {
			return pglib.AcquireTargetWriteLock(ctx, url, true)
		},
	}

	if cfg.SourceURL != "" && !cfg.SkipReplicationCheck {
		a.sourceConn, err = pglib.NewConnPool(ctx, cfg.SourceURL)
		if err != nil {
			conn.Close(ctx)
			return nil, fmt.Errorf("connecting to the source database: %w", err)
		}
	}

	for _, opt := range opts {
		opt(a)
	}

	a.processor, err = wrap(a.sink)
	if err != nil {
		a.Close()
		return nil, err
	}

	return a, nil
}

func WithLogger(l loglib.Logger) Option {
	return func(a *Anonymizer) {
		a.logger = loglib.NewLogger(l).WithFields(loglib.Fields{
			loglib.ModuleField: "anonymizer",
		})
	}
}

// Run anonymizes the configured columns of every configured table. The tables
// are processed one after the other.
func (a *Anonymizer) Run(ctx context.Context) ([]TableResult, error) {
	// the lock keeps the pgstream processes that take it from writing to the
	// target while the anonymizer runs. Older pgstream versions do not take
	// it, so the replication slot check stays as a second check.
	lock, err := a.acquireLock(ctx, a.cfg.TargetURL)
	switch {
	case errors.Is(err, pglib.ErrTargetWriteLockHeld):
		return nil, ErrTargetInUse
	case err != nil:
		return nil, fmt.Errorf("taking the target write lock: %w", err)
	}
	a.lock = lock
	defer func() {
		if err := lock.Release(context.Background()); err != nil {
			a.logger.Warn(err, "releasing the target write lock")
		}
		a.lock = nil
	}()

	if err := a.checkReplicationStopped(ctx); err != nil {
		return nil, err
	}

	if err := a.checkPartitionOverlap(ctx); err != nil {
		return nil, err
	}

	if err := a.ensureProgressTable(ctx); err != nil {
		return nil, err
	}

	results := make([]TableResult, 0, len(a.cfg.Columns))
	for _, tc := range a.cfg.Columns {
		result, err := a.anonymizeTable(ctx, tc)
		if err != nil {
			return results, fmt.Errorf("anonymizing table %s: %w", pglib.QuoteQualifiedIdentifier(tc.Schema, tc.Table), err)
		}
		results = append(results, *result)
	}
	return results, nil
}

func (a *Anonymizer) Close() error {
	var errs error
	if a.processor != nil {
		errs = errors.Join(errs, a.processor.Close())
	}
	if a.sourceConn != nil {
		errs = errors.Join(errs, a.sourceConn.Close(context.Background()))
	}
	return errors.Join(errs, a.conn.Close(context.Background()))
}

// checkReplicationStopped makes sure no pgstream process streams changes into
// the target. A change that streams in while the anonymizer runs can overwrite
// an anonymized value with an original value.
func (a *Anonymizer) checkReplicationStopped(ctx context.Context) error {
	if a.cfg.SkipReplicationCheck {
		a.logger.Warn(nil, "the replication slot check is skipped. Make sure pgstream is stopped")
		return nil
	}
	if a.sourceConn == nil || a.cfg.ReplicationSlot == "" {
		a.logger.Warn(nil, "no source database or replication slot is configured, so the anonymizer cannot check that the replication is stopped. Make sure pgstream is stopped")
		return nil
	}

	var active bool
	err := a.sourceConn.QueryRow(ctx, []any{&active}, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", a.cfg.ReplicationSlot)
	switch {
	case errors.Is(err, pglib.ErrNoRows):
		a.logger.Warn(nil, "the replication slot does not exist on the source database", loglib.Fields{"replication_slot": a.cfg.ReplicationSlot})
		return nil
	case err != nil:
		return fmt.Errorf("checking the replication slot: %w", err)
	case active:
		return fmt.Errorf("replication slot %q: %w", a.cfg.ReplicationSlot, ErrReplicationActive)
	}
	return nil
}

// checkPartitionOverlap makes sure no column is configured on a partitioned
// table and on one of its partitions, and that no partition has a different
// rule than its partitioned table for a column to anonymize. The partitioned
// table reads the rows of all its partitions, so the rows of the partition
// would be anonymized twice, or with the rule of the partitioned table.
func (a *Anonymizer) checkPartitionOverlap(ctx context.Context) error {
	tables := make([]pglib.SchemaTable, len(a.cfg.Columns))
	for i, tc := range a.cfg.Columns {
		tables[i] = tc.schemaTable()
	}
	partitions, err := pglib.DiscoverPartitions(ctx, a.conn, tables)
	if err != nil {
		return err
	}
	// the partitions of the partitioned tables below the listed tables, to
	// know which tables a partition inherits rules from
	var descendants []pglib.SchemaTable
	for _, parent := range partitions {
		descendants = append(descendants, parent...)
	}
	nested, err := pglib.DiscoverPartitions(ctx, a.conn, descendants)
	if err != nil {
		return err
	}

	for _, parent := range a.cfg.Columns {
		for _, partition := range partitions[parent.schemaTable()] {
			for _, other := range a.cfg.Columns {
				if other.schemaTable() != partition {
					continue
				}
				if column := firstCommon(parent.Columns, other.Columns); column != "" {
					return fmt.Errorf("column %q of tables %s and %s: %w", column,
						pglib.QuoteQualifiedIdentifier(parent.Schema, parent.Table),
						pglib.QuoteQualifiedIdentifier(other.Schema, other.Table),
						errPartitionOverlap)
				}
			}
			if err := a.checkPartitionRules(parent, partition, nested); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkPartitionRules makes sure the partition ends up with the rule of the
// partitioned table for each column to anonymize. The rule of a partition is
// its own rule, or the rule of its nearest partitioned table that has one, up
// to the partitioned table to anonymize, so a partition without a rule for the
// column inherits the rule of the partitioned table.
func (a *Anonymizer) checkPartitionRules(parent TableColumns, partition pglib.SchemaTable, nested map[pglib.SchemaTable][]pglib.SchemaTable) error {
	var between []pglib.SchemaTable
	for intermediate, partitions := range nested {
		if slices.Contains(partitions, partition) {
			between = append(between, intermediate)
		}
	}
	pglib.SortNearestFirst(between, nested)
	chain := append([]pglib.SchemaTable{partition}, between...)

	for _, column := range parent.Columns {
		parentRule := a.cfg.ColumnRules[parent.schemaTable()][column]
		for _, table := range chain {
			rule, found := a.cfg.ColumnRules[table][column]
			if !found {
				continue
			}
			if rule != parentRule {
				return fmt.Errorf("column %q of table %s and of its partition %s: %w", column,
					pglib.QuoteQualifiedIdentifier(parent.Schema, parent.Table),
					pglib.QuoteQualifiedIdentifier(partition.Schema, partition.Table),
					errPartitionRule)
			}
			break
		}
	}
	return nil
}

func firstCommon(a, b []string) string {
	for _, value := range a {
		if slices.Contains(b, value) {
			return value
		}
	}
	return ""
}

func (a *Anonymizer) ensureProgressTable(ctx context.Context) error {
	query := fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %[1]s;
CREATE TABLE IF NOT EXISTS %[1]s.%[2]s (
	schema_name text NOT NULL,
	table_name text NOT NULL,
	column_name text NOT NULL,
	last_key text[],
	rows_updated bigint NOT NULL DEFAULT 0,
	completed_at timestamptz,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (schema_name, table_name, column_name)
)`, pglib.QuoteIdentifier(progressSchema), pglib.QuoteIdentifier(progressTable))
	if _, err := a.conn.Exec(ctx, query); err != nil {
		return fmt.Errorf("creating the anonymize progress table: %w", err)
	}
	return nil
}

type tableColumn struct {
	name      string
	typeName  string
	generated bool
}

type tablePlan struct {
	schema string
	table  string
	// partitioned is true for a partitioned table. It has no rows of its own,
	// so it is read and updated together with its partitions.
	partitioned bool
	columns     []string
	keyColumns  []tableColumn
	startKey    []string
}

func (a *Anonymizer) anonymizeTable(ctx context.Context, tc TableColumns) (*TableResult, error) {
	logFields := loglib.Fields{"schema": tc.Schema, "table": tc.Table}
	result := &TableResult{Schema: tc.Schema, Table: tc.Table}

	plan, err := a.planTable(ctx, tc)
	if err != nil {
		return nil, err
	}

	columns, startKey, skipped, err := a.resolveProgress(ctx, tc, plan.partitioned)
	if err != nil {
		return nil, err
	}
	result.SkippedColumns = skipped
	if len(skipped) > 0 {
		a.logger.Warn(nil, "skipping columns that a previous run already anonymized", loglib.Fields{"schema": tc.Schema, "table": tc.Table, "columns": skipped})
	}
	if len(columns) == 0 {
		return result, nil
	}
	result.Columns = columns
	plan.columns = columns
	plan.startKey = startKey

	if startKey != nil {
		a.logger.Info("resuming the anonymization of the table", loglib.MergeFields(logFields, loglib.Fields{"columns": columns, "last_key": startKey}))
	} else {
		a.logger.Info("anonymizing the table", loglib.MergeFields(logFields, loglib.Fields{"columns": columns}))
	}

	if err := a.initProgress(ctx, plan); err != nil {
		return nil, err
	}

	lastKey := plan.startKey
	for {
		// a lost lock session no longer holds the lock, so another pgstream
		// process can start. Stop before the next batch. The batches that
		// are committed are recorded, so a new run continues after them.
		if err := a.lock.Check(ctx); err != nil {
			a.logger.Error(err, "checking the target write lock")
			return nil, errTargetLockLost
		}
		rowsRead, rowsUpdated, newKey, err := a.anonymizeBatch(ctx, plan, lastKey)
		if err != nil {
			return nil, err
		}
		result.RowsUpdated += rowsUpdated
		if rowsRead == 0 {
			break
		}
		lastKey = newKey
		a.logger.Debug("anonymized batch", loglib.MergeFields(logFields, loglib.Fields{"rows_read": rowsRead, "rows_updated": rowsUpdated, "last_key": lastKey}))
	}

	if err := a.completeProgress(ctx, plan); err != nil {
		return nil, err
	}

	a.logger.Info("anonymized the table", loglib.MergeFields(logFields, loglib.Fields{"columns": columns, "rows_updated": result.RowsUpdated}))
	return result, nil
}

const tableColumnsQuery = `SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attgenerated <> '' OR a.attidentity = 'a', c.relkind = 'p'
	FROM pg_attribute a
	JOIN pg_class c ON c.oid = a.attrelid
	WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped`

// planTable validates that the configured columns can be anonymized in place,
// and gets the primary key the table is read with.
func (a *Anonymizer) planTable(ctx context.Context, tc TableColumns) (*tablePlan, error) {
	rows, err := a.conn.Query(ctx, tableColumnsQuery, pglib.QuoteQualifiedIdentifier(tc.Schema, tc.Table))
	if err != nil {
		return nil, fmt.Errorf("querying the table columns: %w", err)
	}
	columns := map[string]tableColumn{}
	partitioned := false
	for rows.Next() {
		var col tableColumn
		if err := rows.Scan(&col.name, &col.typeName, &col.generated, &partitioned); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning the table columns: %w", err)
		}
		columns[col.name] = col
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("querying the table columns: %w", err)
	}
	if len(columns) == 0 {
		return nil, errTableNotFound
	}

	pkColumns, err := pglib.GetPrimaryKeyColumns(ctx, a.conn, tc.Schema, tc.Table)
	if err != nil {
		return nil, err
	}
	if len(pkColumns) == 0 {
		return nil, errNoPrimaryKey
	}

	plan := &tablePlan{schema: tc.Schema, table: tc.Table, partitioned: partitioned}
	for _, pk := range pkColumns {
		plan.keyColumns = append(plan.keyColumns, columns[pk])
	}

	for _, name := range tc.Columns {
		col, found := columns[name]
		if !found {
			return nil, fmt.Errorf("column %q: %w", name, errColumnNotFound)
		}
		if col.generated {
			return nil, fmt.Errorf("column %q: %w", name, errGeneratedColumn)
		}
		if slices.Contains(pkColumns, name) {
			return nil, fmt.Errorf("column %q: %w", name, errPrimaryKeyColumn)
		}
	}

	return plan, nil
}

const progressQuery = `SELECT column_name, last_key, completed_at IS NOT NULL, rows_updated
	FROM pgstream.anonymize_progress
	WHERE schema_name = $1 AND table_name = $2 AND column_name = ANY($3)`

// resolveProgress returns the columns that are still to anonymize, and the
// primary key of the last row a previous run anonymized for them. The columns
// that a previous run completed are skipped. The columns that are still to
// anonymize must be at the same point, else some values would be transformed
// twice. Versions that did not anonymize partitioned tables recorded a
// partitioned table as completed without a row updated, so a completed
// partitioned table that has no row updated is not skipped.
func (a *Anonymizer) resolveProgress(ctx context.Context, tc TableColumns, partitioned bool) (columns, startKey, skipped []string, err error) {
	rows, err := a.conn.Query(ctx, progressQuery, tc.Schema, tc.Table, tc.Columns)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("querying the anonymize progress: %w", err)
	}
	defer rows.Close()

	type progress struct {
		lastKey     []string
		completed   bool
		rowsUpdated int64
	}
	progressByColumn := map[string]progress{}
	for rows.Next() {
		var column string
		var p progress
		if err := rows.Scan(&column, &p.lastKey, &p.completed, &p.rowsUpdated); err != nil {
			return nil, nil, nil, fmt.Errorf("scanning the anonymize progress: %w", err)
		}
		progressByColumn[column] = p
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, fmt.Errorf("querying the anonymize progress: %w", err)
	}

	first := true
	for _, column := range tc.Columns {
		p := progressByColumn[column]
		if partitioned && p.completed && p.rowsUpdated == 0 {
			p.completed = false
		}
		if p.completed {
			skipped = append(skipped, column)
			continue
		}
		if first {
			startKey = p.lastKey
			first = false
		} else if !slices.Equal(startKey, p.lastKey) || (startKey == nil) != (p.lastKey == nil) {
			return nil, nil, nil, fmt.Errorf("columns %s: %w", strings.Join(tc.Columns, ", "), errMismatchedProgress)
		}
		columns = append(columns, column)
	}
	return columns, startKey, skipped, nil
}

func (a *Anonymizer) initProgress(ctx context.Context, plan *tablePlan) error {
	_, err := a.conn.Exec(ctx, `INSERT INTO pgstream.anonymize_progress (schema_name, table_name, column_name)
	SELECT $1, $2, unnest($3::text[])
	ON CONFLICT (schema_name, table_name, column_name) DO UPDATE SET completed_at = NULL, updated_at = now()
	WHERE anonymize_progress.completed_at IS NOT NULL AND anonymize_progress.rows_updated = 0`, plan.schema, plan.table, plan.columns)
	if err != nil {
		return fmt.Errorf("recording the anonymize progress: %w", err)
	}
	return nil
}

func (a *Anonymizer) completeProgress(ctx context.Context, plan *tablePlan) error {
	_, err := a.conn.Exec(ctx, `UPDATE pgstream.anonymize_progress SET completed_at = now(), updated_at = now()
	WHERE schema_name = $1 AND table_name = $2 AND column_name = ANY($3)`, plan.schema, plan.table, plan.columns)
	if err != nil {
		return fmt.Errorf("recording the anonymize progress: %w", err)
	}
	return nil
}

// anonymizeBatch anonymizes the batch of rows that follows lastKey, in a
// single transaction that also records the progress. It returns the number of
// rows read and updated, and the primary key of the last row read.
func (a *Anonymizer) anonymizeBatch(ctx context.Context, plan *tablePlan, lastKey []string) (rowsRead, rowsUpdated int64, newKey []string, err error) {
	err = a.conn.ExecInTx(ctx, func(tx pglib.Tx) error {
		rowsRead, rowsUpdated, newKey = 0, 0, nil

		if a.cfg.DisableTriggers {
			if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role = replica"); err != nil {
				return fmt.Errorf("disabling triggers: %w", err)
			}
		}

		rows, err := tx.Query(ctx, buildSelectQuery(plan, lastKey != nil, a.cfg.batchSize()), keyArgs(lastKey)...)
		if err != nil {
			return fmt.Errorf("reading the rows: %w", err)
		}
		events, keys, err := a.readRows(ctx, plan, rows)
		if err != nil {
			return err
		}
		rowsRead = int64(len(events))
		if rowsRead == 0 {
			return nil
		}
		newKey = keys[len(keys)-1]

		queries := make([]pglib.BatchQuery, 0, len(events))
		for i, event := range events {
			query, err := a.buildUpdateQuery(ctx, plan, event, keys[i])
			if err != nil {
				return err
			}
			if query != nil {
				queries = append(queries, *query)
			}
		}
		if len(queries) > 0 {
			if err := tx.ExecBatch(ctx, queries); err != nil {
				return fmt.Errorf("writing the anonymized rows: %w", err)
			}
		}
		rowsUpdated = int64(len(queries))

		_, err = tx.Exec(ctx, `UPDATE pgstream.anonymize_progress
		SET last_key = $4, rows_updated = rows_updated + $5, updated_at = now()
		WHERE schema_name = $1 AND table_name = $2 AND column_name = ANY($3)`,
			plan.schema, plan.table, plan.columns, newKey, rowsUpdated)
		if err != nil {
			return fmt.Errorf("recording the anonymize progress: %w", err)
		}
		return nil
	})
	return rowsRead, rowsUpdated, newKey, err
}

// readRows reads the selected rows into wal events, and returns them with the
// text form of the primary key of each row. The text form of the primary key
// is selected after the table columns.
func (a *Anonymizer) readRows(ctx context.Context, plan *tablePlan, rows pglib.Rows) ([]*wal.Event, [][]string, error) {
	defer rows.Close()

	fields := rows.FieldDescriptions()
	tableFields := len(fields) - len(plan.keyColumns)
	if tableFields < 0 {
		return nil, nil, fmt.Errorf("unexpected number of columns in the result: %d", len(fields))
	}
	types := make([]string, tableFields)
	for i := range tableFields {
		typeName, err := a.mapper.TypeForOID(ctx, fields[i].DataTypeOID)
		if err != nil {
			return nil, nil, fmt.Errorf("resolving the type of column %q: %w", fields[i].Name, err)
		}
		types[i] = typeName
	}

	events := []*wal.Event{}
	keys := [][]string{}
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, nil, fmt.Errorf("reading the row values: %w", err)
		}
		columns := make([]wal.Column, tableFields)
		for i := range tableFields {
			columns[i] = wal.Column{Name: fields[i].Name, Type: types[i], Value: values[i]}
		}
		key := make([]string, len(plan.keyColumns))
		for i := range plan.keyColumns {
			s, ok := values[tableFields+i].(string)
			if !ok {
				return nil, nil, fmt.Errorf("primary key column %q is null", plan.keyColumns[i].name)
			}
			key[i] = s
		}
		events = append(events, &wal.Event{
			CommitPosition: wal.CommitPosition(wal.ZeroLSN),
			Data: &wal.Data{
				Action:  "U",
				LSN:     wal.ZeroLSN,
				Schema:  plan.schema,
				Table:   plan.table,
				Columns: columns,
			},
		})
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("reading the rows: %w", err)
	}
	return events, keys, nil
}

// buildUpdateQuery transforms the row and returns the query that writes the
// transformed values of the planned columns. It returns nil when all the
// planned columns are null, since a null value is not transformed.
func (a *Anonymizer) buildUpdateQuery(ctx context.Context, plan *tablePlan, event *wal.Event, key []string) (*pglib.BatchQuery, error) {
	original := make(map[string]any, len(plan.columns))
	hasValue := false
	for _, col := range event.Data.Columns {
		if slices.Contains(plan.columns, col.Name) {
			original[col.Name] = col.Value
			if col.Value != nil {
				hasValue = true
			}
		}
	}
	if !hasValue {
		return nil, nil
	}

	a.sink.event = nil
	if err := a.processor.ProcessWALEvent(ctx, event); err != nil {
		return nil, fmt.Errorf("transforming the row: %w", err)
	}
	if a.sink.event == nil || a.sink.event.Data == nil {
		return nil, errRowDropped
	}

	setClauses := make([]string, 0, len(plan.columns))
	args := make([]any, 0, len(plan.columns)+len(key))
	for _, col := range a.sink.event.Data.Columns {
		if _, found := original[col.Name]; !found {
			continue
		}
		args = append(args, pgwriter.QueryArgValue(col.Type, col.Value))
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", pglib.QuoteIdentifier(col.Name), len(args)))
	}

	whereClauses := make([]string, 0, len(key))
	for i, keyCol := range plan.keyColumns {
		args = append(args, key[i])
		whereClauses = append(whereClauses, fmt.Sprintf("%s = $%d::text::%s", pglib.QuoteIdentifier(keyCol.name), len(args), keyCol.typeName))
	}

	return &pglib.BatchQuery{
		SQL: fmt.Sprintf("UPDATE %s%s SET %s WHERE %s",
			plan.onlyClause(),
			pglib.QuoteQualifiedIdentifier(plan.schema, plan.table),
			strings.Join(setClauses, ", "),
			strings.Join(whereClauses, " AND ")),
		Args: args,
	}, nil
}

// buildSelectQuery returns the query that reads the next batch of rows in
// primary key order, and locks them. The text form of the primary key columns
// is selected after the table columns, so that the batch can record where it
// stopped. When afterKey is true, the query reads the rows after the primary
// key given in the query arguments.
func buildSelectQuery(plan *tablePlan, afterKey bool, batchSize uint) string {
	keyNames := make([]string, len(plan.keyColumns))
	keySelect := make([]string, len(plan.keyColumns))
	keyParams := make([]string, len(plan.keyColumns))
	for i, col := range plan.keyColumns {
		keyNames[i] = pglib.QuoteIdentifier(col.name)
		keySelect[i] = fmt.Sprintf("%s::text AS %s%d", keyNames[i], keyAliasPrefix, i)
		keyParams[i] = fmt.Sprintf("$%d::text::%s", i+1, col.typeName)
	}

	where := ""
	if afterKey {
		where = fmt.Sprintf(" WHERE (%s) > (%s)", strings.Join(keyNames, ", "), strings.Join(keyParams, ", "))
	}

	return fmt.Sprintf("SELECT t.*, %s FROM %s%s AS t%s ORDER BY %s LIMIT %d FOR UPDATE",
		strings.Join(keySelect, ", "),
		plan.onlyClause(),
		pglib.QuoteQualifiedIdentifier(plan.schema, plan.table),
		where,
		strings.Join(keyNames, ", "),
		batchSize)
}

// onlyClause keeps the queries of an ordinary table from reaching the tables
// that inherit from it. A partitioned table is the exception, since its rows
// are stored in its partitions.
func (p *tablePlan) onlyClause() string {
	if p.partitioned {
		return ""
	}
	return "ONLY "
}

func keyArgs(key []string) []any {
	args := make([]any, len(key))
	for i, k := range key {
		args[i] = k
	}
	return args
}

// captureSink is the processor at the end of the transformation layer. It
// keeps the last event it received.
type captureSink struct {
	event *wal.Event
}

func (s *captureSink) ProcessWALEvent(_ context.Context, event *wal.Event) error {
	s.event = event
	return nil
}

func (s *captureSink) Close() error { return nil }

func (s *captureSink) Name() string { return "anonymize" }
