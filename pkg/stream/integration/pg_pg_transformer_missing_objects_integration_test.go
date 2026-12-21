// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
	"github.com/xataio/pgstream/pkg/stream"
	"github.com/xataio/pgstream/pkg/wal/processor/transformer"
)

// Test_PostgresToPostgres_TransformerRulesForMissingObjects covers rules that
// are configured before the column or table they name exists. The stream runs
// in strict validation mode, so the DDL that adds them must be accepted, and
// the values that follow must be transformed.
func Test_PostgresToPostgres_TransformerRulesForMissingObjects(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// the replication slot has to exist before the tables are created, so
	// that the DDL that creates them on the target is replayed from the slot
	listenerCfg := testPostgresListenerCfg(t)

	existingTable := "missing_rules_existing"
	futureTable := "missing_rules_future"
	execQuery(t, ctx, fmt.Sprintf("CREATE TABLE %s(id serial primary key, name text)", existingTable))

	processorCfg := testPostgresProcessorCfgWithTransformer(pgurl)
	processorCfg.Transformer = &transformer.Config{
		ValidationMode: "strict",
		TransformerRules: []transformer.TableRules{
			{
				Schema:         "public",
				Table:          existingTable,
				ValidationMode: "strict",
				ColumnRules: map[string]transformer.TransformerRules{
					"id":   {Name: "noop"},
					"name": {Name: "noop"},
					// not added yet
					"phone_number": {Name: "literal_string", Parameters: map[string]any{"literal": "masked-phone"}},
				},
			},
			{
				// not created yet
				Schema:         "public",
				Table:          futureTable,
				ValidationMode: "strict",
				ColumnRules: map[string]transformer.TransformerRules{
					"id":    {Name: "noop"},
					"email": {Name: "literal_string", Parameters: map[string]any{"literal": "masked-email"}},
				},
			},
		},
	}
	runStream(t, ctx, &stream.Config{
		Listener:  listenerCfg,
		Processor: processorCfg,
	})

	execQuery(t, ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN phone_number text", existingTable))
	execQuery(t, ctx, fmt.Sprintf("INSERT INTO %s(name, phone_number) VALUES('alice', '555-0100')", existingTable))
	execQuery(t, ctx, fmt.Sprintf("CREATE TABLE %s(id int primary key, email text)", futureTable))
	execQuery(t, ctx, fmt.Sprintf("INSERT INTO %s(id, email) VALUES(1, 'alice@example.com')", futureTable))

	targetConn, err := pglib.NewConn(ctx, targetPGURL)
	require.NoError(t, err)
	defer targetConn.Close(ctx)

	require.Equal(t, "masked-phone", waitForTargetValue(t, ctx, targetConn, fmt.Sprintf("SELECT phone_number FROM %s WHERE name = 'alice'", existingTable)))
	require.Equal(t, "masked-email", waitForTargetValue(t, ctx, targetConn, fmt.Sprintf("SELECT email FROM %s WHERE id = 1", futureTable)))
}

// waitForTargetValue polls the target until the query returns a row, and
// returns its single text value.
func waitForTargetValue(t *testing.T, ctx context.Context, conn pglib.Querier, query string) string {
	t.Helper()

	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-timer.C:
			t.Fatalf("timeout waiting for target query: %s", query)
			return ""
		case <-ticker.C:
			var value string
			if err := conn.QueryRow(ctx, []any{&value}, query); err == nil {
				return value
			}
		}
	}
}
