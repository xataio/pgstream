// SPDX-License-Identifier: Apache-2.0

package anonymize

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pglib "github.com/xataio/pgstream/internal/postgres"
	loglib "github.com/xataio/pgstream/pkg/log"
)

func TestParseColumns(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		columns []string
		want    []TableColumns
		wantErr error
	}{
		{
			name:    "groups and sorts columns by table, with public as the default schema",
			columns: []string{"users.phone", "public.users.email", "billing.orders.address", "users.email"},
			want: []TableColumns{
				{Schema: "billing", Table: "orders", Columns: []string{"address"}},
				{Schema: "public", Table: "users", Columns: []string{"email", "phone"}},
			},
		},
		{
			name:    "error - missing column",
			columns: []string{"users"},
			wantErr: errInvalidColumnName,
		},
		{
			name:    "error - too many parts",
			columns: []string{"a.b.c.d"},
			wantErr: errInvalidColumnName,
		},
		{
			name:    "error - wildcard",
			columns: []string{"public.users.*"},
			wantErr: errInvalidColumnName,
		},
		{
			name:    "error - empty part",
			columns: []string{"public..email"},
			wantErr: errInvalidColumnName,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseColumns(tc.columns)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("error - no columns", func(t *testing.T) {
		t.Parallel()
		_, err := ParseColumns(nil)
		require.Error(t, err)
	})
}

func TestBuildSelectQuery(t *testing.T) {
	t.Parallel()

	plan := &tablePlan{
		schema: "public",
		table:  "orders",
		keyColumns: []tableColumn{
			{name: "tenant", typeName: "integer"},
			{name: "id", typeName: "uuid"},
		},
	}

	require.Equal(t,
		`SELECT t.*, "tenant"::text AS __pgstream_anonymize_key_0, "id"::text AS __pgstream_anonymize_key_1 FROM ONLY "public"."orders" AS t ORDER BY "tenant", "id" LIMIT 100 FOR UPDATE`,
		buildSelectQuery(plan, false, 100))

	require.Equal(t,
		`SELECT t.*, "tenant"::text AS __pgstream_anonymize_key_0, "id"::text AS __pgstream_anonymize_key_1 FROM ONLY "public"."orders" AS t WHERE ("tenant", "id") > ($1::text::integer, $2::text::uuid) ORDER BY "tenant", "id" LIMIT 100 FOR UPDATE`,
		buildSelectQuery(plan, true, 100))
}

func TestBuildSelectQuery_partitioned(t *testing.T) {
	t.Parallel()

	plan := &tablePlan{
		schema:      "public",
		table:       "ev",
		partitioned: true,
		keyColumns:  []tableColumn{{name: "id", typeName: "bigint"}},
	}

	// a partitioned table is read together with its partitions
	require.Equal(t,
		`SELECT t.*, "id"::text AS __pgstream_anonymize_key_0 FROM "public"."ev" AS t ORDER BY "id" LIMIT 100 FOR UPDATE`,
		buildSelectQuery(plan, false, 100))
}

func TestTablePlan_onlyClause(t *testing.T) {
	t.Parallel()

	require.Equal(t, "ONLY ", (&tablePlan{}).onlyClause())
	require.Equal(t, "", (&tablePlan{partitioned: true}).onlyClause())
}

func TestAnonymizer_Run_TargetLock(t *testing.T) {
	t.Parallel()

	errTest := errors.New("oh noes")

	tests := []struct {
		name    string
		lockErr error
		wantErr error
	}{
		{
			name:    "another pgstream process holds the lock",
			lockErr: pglib.ErrTargetWriteLockHeld,
			wantErr: ErrTargetInUse,
		},
		{
			name:    "the lock cannot be taken",
			lockErr: errTest,
			wantErr: errTest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := &Anonymizer{
				logger: loglib.NewNoopLogger(),
				cfg:    &Config{TargetURL: "postgres://target"},
				acquireLock: func(context.Context, string) (targetLock, error) {
					return nil, tc.lockErr
				},
			}
			_, err := a.Run(context.Background())
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}
