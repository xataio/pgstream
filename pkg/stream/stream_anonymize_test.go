// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/xataio/pgstream/pkg/anonymize"
	loglib "github.com/xataio/pgstream/pkg/log"
	pgwriter "github.com/xataio/pgstream/pkg/wal/processor/postgres"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

func TestAnonymizeRules(t *testing.T) {
	t.Parallel()

	emailRule := transformer.TransformerRules{Name: "neosync_email"}
	phoneRule := transformer.TransformerRules{Name: "greenmask_string"}
	configured := []transformer.TableRules{
		{
			Table: "users", // no schema means public
			ColumnRules: map[string]transformer.TransformerRules{
				"email": emailRule,
				"phone": phoneRule,
				"id":    {Name: "noop"},
				"name":  {},
			},
		},
	}

	tests := []struct {
		name    string
		columns []anonymize.TableColumns
		want    []transformer.TableRules
		wantErr error
	}{
		{
			name:    "only the rules of the given columns",
			columns: []anonymize.TableColumns{{Schema: "public", Table: "users", Columns: []string{"email"}}},
			want: []transformer.TableRules{
				{Schema: "public", Table: "users", ColumnRules: map[string]transformer.TransformerRules{"email": emailRule}},
			},
		},
		{
			name:    "error - column without a rule",
			columns: []anonymize.TableColumns{{Schema: "public", Table: "users", Columns: []string{"address"}}},
			wantErr: errAnonymizeNoRule,
		},
		{
			name:    "error - noop rule",
			columns: []anonymize.TableColumns{{Schema: "public", Table: "users", Columns: []string{"id"}}},
			wantErr: errAnonymizeNoRule,
		},
		{
			name:    "error - rule without a transformer",
			columns: []anonymize.TableColumns{{Schema: "public", Table: "users", Columns: []string{"name"}}},
			wantErr: errAnonymizeNoRule,
		},
		{
			name:    "error - other schema",
			columns: []anonymize.TableColumns{{Schema: "billing", Table: "users", Columns: []string{"email"}}},
			wantErr: errAnonymizeNoRule,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := anonymizeRules(configured, tc.columns)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestAnonymize_InvalidConfig(t *testing.T) {
	t.Parallel()

	rules := &transformer.Config{TransformerRules: []transformer.TableRules{{Table: "users"}}}
	pgTarget := &PostgresProcessorConfig{BatchWriter: pgwriter.Config{URL: "postgres://target"}}

	tests := []struct {
		name    string
		config  *Config
		wantErr error
	}{
		{
			name:    "no postgres target",
			config:  &Config{Processor: ProcessorConfig{Transformer: rules}},
			wantErr: errAnonymizeRequiresPostgresTarget,
		},
		{
			name:    "no rules",
			config:  &Config{Processor: ProcessorConfig{Postgres: pgTarget}},
			wantErr: errAnonymizeRequiresRules,
		},
		{
			name: "inferred rules",
			config: &Config{Processor: ProcessorConfig{Postgres: pgTarget, Transformer: &transformer.Config{
				TransformerRules:        rules.TransformerRules,
				InferFromSecurityLabels: true,
			}}},
			wantErr: errAnonymizeInferredRules,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Anonymize(context.Background(), loglib.NewNoopLogger(), tc.config, nil, AnonymizeOptions{Columns: []string{"users.email"}})
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}
