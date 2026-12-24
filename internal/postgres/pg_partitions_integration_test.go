// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xataio/pgstream/internal/testcontainers"
)

func Test_DiscoverPartitions(t *testing.T) {
	if os.Getenv("PGSTREAM_INTEGRATION_TESTS") == "" {
		t.Skip("skipping integration test...")
	}

	ctx := context.Background()

	var pgURL string
	cleanup, err := testcontainers.SetupPostgresContainer(ctx, &pgURL, testcontainers.Postgres17)
	require.NoError(t, err)
	defer cleanup()

	conn, err := NewConn(ctx, pgURL)
	require.NoError(t, err)
	defer conn.Close(ctx)

	_, err = conn.Exec(ctx, `
		CREATE SCHEMA arch;

		CREATE TABLE range_parent (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
		CREATE TABLE range_new PARTITION OF range_parent FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
		CREATE TABLE arch.range_old PARTITION OF range_parent FOR VALUES FROM ('2020-01-01') TO ('2025-01-01');

		CREATE TABLE list_parent (id bigint, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
		CREATE TABLE list_eu PARTITION OF list_parent FOR VALUES IN ('de', 'fr');
		CREATE TABLE list_other PARTITION OF list_parent DEFAULT;

		CREATE TABLE hash_parent (id bigint PRIMARY KEY) PARTITION BY HASH (id);
		CREATE TABLE hash_0 PARTITION OF hash_parent FOR VALUES WITH (MODULUS 2, REMAINDER 0);
		CREATE TABLE hash_1 PARTITION OF hash_parent FOR VALUES WITH (MODULUS 2, REMAINDER 1);

		CREATE TABLE multi (id bigint, ts date, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts);
		CREATE TABLE multi_2024 PARTITION OF multi FOR VALUES FROM ('2024-01-01') TO ('2025-01-01') PARTITION BY HASH (id);
		CREATE TABLE multi_2024_h0 PARTITION OF multi_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
		CREATE TABLE multi_2024_h1 PARTITION OF multi_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 1);

		CREATE TABLE "Mixed_Parent" (id bigint PRIMARY KEY) PARTITION BY HASH (id);
		CREATE TABLE "Mixed_Child" PARTITION OF "Mixed_Parent" FOR VALUES WITH (MODULUS 1, REMAINDER 0);

		CREATE TABLE empty_parent (id bigint PRIMARY KEY) PARTITION BY HASH (id);
		CREATE TABLE plain (id bigint PRIMARY KEY);
		CREATE TABLE inh_parent (id bigint);
		CREATE TABLE inh_child () INHERITS (inh_parent);
	`)
	require.NoError(t, err)

	pub := func(table string) SchemaTable { return SchemaTable{Schema: "public", Table: table} }

	partitions, err := DiscoverPartitions(ctx, conn, []SchemaTable{
		pub("range_parent"), pub("list_parent"), pub("hash_parent"), pub("multi"), pub("Mixed_Parent"),
		pub("empty_parent"), pub("plain"), pub("inh_parent"), pub("missing"), pub("range_new"),
		{Schema: "missing", Table: "range_parent"},
	})
	require.NoError(t, err)
	require.Equal(t, map[SchemaTable][]SchemaTable{
		pub("range_parent"): {{Schema: "arch", Table: "range_old"}, pub("range_new")},
		pub("list_parent"):  {pub("list_eu"), pub("list_other")},
		pub("hash_parent"):  {pub("hash_0"), pub("hash_1")},
		pub("multi"):        {pub("multi_2024"), pub("multi_2024_h0"), pub("multi_2024_h1")},
		pub("Mixed_Parent"): {pub("Mixed_Child")},
	}, partitions)

	t.Run("no tables", func(t *testing.T) {
		partitions, err := DiscoverPartitions(ctx, conn, nil)
		require.NoError(t, err)
		require.Empty(t, partitions)
	})
}
