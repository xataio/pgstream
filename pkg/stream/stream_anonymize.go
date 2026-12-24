// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pglib "github.com/xataio/pgstream/internal/postgres"
	"github.com/xataio/pgstream/pkg/anonymize"
	loglib "github.com/xataio/pgstream/pkg/log"
	"github.com/xataio/pgstream/pkg/otel"
	"github.com/xataio/pgstream/pkg/wal/processor"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

// AnonymizeOptions are the options of the anonymization of existing rows.
type AnonymizeOptions struct {
	// Columns are the columns to anonymize, in the format schema.table.column
	// or table.column.
	Columns              []string
	BatchSize            uint
	SkipReplicationCheck bool
}

var (
	errAnonymizeRequiresPostgresTarget = errors.New("anonymize requires a postgres target")
	errAnonymizeRequiresRules          = errors.New("anonymize requires transformation rules")
	errAnonymizeInferredRules          = errors.New("anonymize does not support rules inferred from security labels")
	errAnonymizeNoRule                 = errors.New("no transformation rule is configured for the column")
)

// Anonymize applies the configured transformation rules of the given columns
// to the rows that are already in the postgres target. The replication must
// be stopped while it runs.
func Anonymize(ctx context.Context, logger loglib.Logger, config *Config, instrumentation *otel.Instrumentation, opts AnonymizeOptions) ([]anonymize.TableResult, error) {
	if config.Processor.Postgres == nil || config.Processor.Postgres.BatchWriter.URL == "" {
		return nil, errAnonymizeRequiresPostgresTarget
	}
	if config.Processor.Transformer.HasNoRules() {
		return nil, errAnonymizeRequiresRules
	}
	if config.Processor.Transformer.InferFromSecurityLabels {
		return nil, errAnonymizeInferredRules
	}

	tableColumns, err := anonymize.ParseColumns(opts.Columns)
	if err != nil {
		return nil, err
	}

	rules, err := anonymizeRules(config.Processor.Transformer.TransformerRules, tableColumns)
	if err != nil {
		return nil, err
	}

	// the layer only holds the rules of the columns to anonymize. The other
	// tables and columns are not read or written, so they do not need rules.
	layerConfig := &Config{
		Processor: ProcessorConfig{
			Postgres: config.Processor.Postgres,
			Transformer: &transformer.Config{
				TransformerRules: rules,
				OnError:          config.Processor.Transformer.OnError,
			},
		},
	}
	sourceURL := config.SourcePostgresURL()
	if sourceURL != "" {
		layerConfig.Listener.Postgres = &PostgresListenerConfig{URL: sourceURL}
	}

	replicationSlot := config.PostgresReplicationSlot()
	if replicationSlot == "" && sourceURL != "" {
		replicationSlot, err = getReplicationSlotName(sourceURL)
		if err != nil {
			return nil, fmt.Errorf("getting the replication slot name: %w", err)
		}
	}

	closerAgg := &closerAggregator{}
	defer func() {
		if err := closerAgg.close(); err != nil {
			logger.Error(err, "closing the transformation layer resources")
		}
	}()

	anonymizer, err := anonymize.New(ctx, &anonymize.Config{
		TargetURL:            config.Processor.Postgres.BatchWriter.URL,
		SourceURL:            sourceURL,
		ReplicationSlot:      replicationSlot,
		Columns:              tableColumns,
		ColumnRules:          columnRuleIDs(config.Processor.Transformer.TransformerRules),
		BatchSize:            opts.BatchSize,
		DisableTriggers:      config.Processor.Postgres.BatchWriter.DisableTriggers,
		SkipReplicationCheck: opts.SkipReplicationCheck,
	}, func(p processor.Processor) (processor.Processor, error) {
		return newTransformerLayer(ctx, layerConfig, logger, p, instrumentation, closerAgg)
	}, anonymize.WithLogger(logger))
	if err != nil {
		return nil, err
	}
	defer anonymizer.Close()

	return anonymizer.Run(ctx)
}

// anonymizeRules returns the configured transformation rules of the given
// columns. Every column must have a rule with a transformer.
func anonymizeRules(configured []transformer.TableRules, tableColumns []anonymize.TableColumns) ([]transformer.TableRules, error) {
	rules := make([]transformer.TableRules, 0, len(tableColumns))
	for _, tc := range tableColumns {
		tableRules := transformer.TableRules{
			Schema:      tc.Schema,
			Table:       tc.Table,
			ColumnRules: make(map[string]transformer.TransformerRules, len(tc.Columns)),
		}
		for _, column := range tc.Columns {
			rule, found := findColumnRule(configured, tc.Schema, tc.Table, column)
			if !found || rule.Name == "" || rule.Name == "noop" {
				return nil, fmt.Errorf("column %s.%s.%s: %w", tc.Schema, tc.Table, column, errAnonymizeNoRule)
			}
			tableRules.ColumnRules[column] = rule
		}
		rules = append(rules, tableRules)
	}
	return rules, nil
}

// columnRuleIDs identifies the configured rule of each column, so that the
// anonymizer can compare the rules of a partitioned table and of its partitions.
func columnRuleIDs(configured []transformer.TableRules) map[pglib.SchemaTable]map[string]string {
	ids := make(map[pglib.SchemaTable]map[string]string, len(configured))
	for _, tableRules := range configured {
		schema := tableRules.Schema
		if schema == "" {
			schema = "public"
		}
		table := pglib.SchemaTable{Schema: pglib.UnquoteIdentifier(schema), Table: pglib.UnquoteIdentifier(tableRules.Table)}
		if ids[table] == nil {
			ids[table] = make(map[string]string, len(tableRules.ColumnRules))
		}
		for column, rule := range tableRules.ColumnRules {
			// json sorts the map keys, so equal rules have equal ids
			id, err := json.Marshal(rule)
			if err != nil {
				id = []byte(fmt.Sprintf("%+v", rule))
			}
			ids[table][column] = string(id)
		}
	}
	return ids
}

func findColumnRule(configured []transformer.TableRules, schema, table, column string) (transformer.TransformerRules, bool) {
	for _, tableRules := range configured {
		ruleSchema := tableRules.Schema
		if ruleSchema == "" {
			ruleSchema = "public"
		}
		if ruleSchema != schema || tableRules.Table != table {
			continue
		}
		if rule, found := tableRules.ColumnRules[column]; found {
			return rule, true
		}
	}
	return transformer.TransformerRules{}, false
}
