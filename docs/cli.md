# ⌨️ CLI Documentation

pgstream is a command-line tool for streaming PostgreSQL data changes to various targets. This document covers all available commands and their usage.

- [Installation](#installation)
- [Global Flags](#global-flags)
- [Commands](#commands)
  - [init](#init)
  - [run](#run)
  - [snapshot](#snapshot)
  - [status](#status)
  - [validate](#validate)
  - [destroy](#destroy)
  - [tear-down](#tear-down)
  - [version](#version)
- [Configuration](#configuration)
- [Examples](#examples)
- [Troubleshooting](#troubleshooting)

## Installation

```bash
# Download the latest release
curl -L https://github.com/xataio/pgstream/releases/latest/download/pgstream.linux.amd64 -o pgstream
chmod +x pgstream
sudo mv pgstream /usr/local/bin/

# Or use go install
go install github.com/xataio/pgstream@latest

# Or build from source
git clone https://github.com/xataio/pgstream.git
cd pgstream
go build -o pgstream ./cmd

# Or install via homebrew on macOS or Linux
brew tap xataio/pgstream
brew install pgstream
```

## Global Flags

These flags are available for all commands:

| Flag             | Description                                                                         | Default   |
| ---------------- | ----------------------------------------------------------------------------------- | --------- |
| `--config`, `-c` | .env or .yaml config file to use with pgstream if any                               | -         |
| `--log-level`    | Log level for the application. One of trace, debug, info, warn, error, fatal, panic | `debug`   |
| `--log-format`   | Log output format. One of `console` (human-readable) or `json` (structured)         | `console` |
| `--no-color`     | Disable ANSI color codes in console log output (ignored when `--log-format=json`)   | `false`   |
| `--help`, `-h`   | Show help information                                                               | -         |

Every global flag also has an equivalent `PGSTREAM_`-prefixed environment variable (for example, `PGSTREAM_LOG_FORMAT=json`, `PGSTREAM_LOG_NO_COLOR=true`). Use `--log-format=json` when shipping logs to cloud aggregators like GCP Cloud Logging or Datadog that parse structured JSON.

## Commands

### init

Initialises pgstream, creating the replication slot and the relevant tables/functions/triggers under the configured internal pgstream schema. It performs the same operations as the `--init` flag on the `run` command.

```bash
pgstream init [flags]
```

**Description:**
The `init` command prepares your PostgreSQL database for streaming by:

- Creating a logical replication slot with the specified name
- Creating the internal pgstream schema for tracking changes
- Setting up necessary functions and triggers for change data capture
- Configuring the database objects required for logical replication

**Prerequisites:**

- PostgreSQL must have `wal_level = logical`
- User must have replication privileges (`REPLICATION` role)
- `max_replication_slots` must allow for additional slots
- User must have privileges to create schemas, functions, and triggers

**Flags:**

- `--postgres-url` - Source postgres URL where pgstream setup will be run
- `--replication-slot` - Name of the postgres replication slot to be created by pgstream on the source url
- `--with-injector` - Whether to initialize pgstream with the injector database migrations. Required for search targets (OpenSearch/Elasticsearch)
- `--migrations-only` - Whether to only run the database migrations without creating the replication slot
- `--slot-only` - Whether to only create the replication slot, without running the database migrations

**Examples:**

```bash
pgstream init --postgres-url <source-postgres-url> --replication-slot <replication-slot-name>
pgstream init -c config.yaml
pgstream init -c config.env
pgstream init -c config.yaml --migrations-only
pgstream init --postgres-url <replica-postgres-url> --slot-only
```

**Note:** The `--migrations-only` flag runs only the database migrations (creating the pgstream schema, tables, functions, and triggers) without creating the replication slot. This is useful when you want to set up the schema separately or when using different database credentials for migrations versus replication.

**Note:** The `--slot-only` flag is the complement: it creates only the replication slot, skipping the schema and migrations entirely. This is what a **read replica** source needs, since a standby is read only and cannot take the migrations, while the schema and event trigger reach it through physical replication from the primary. See [Running pgstream from a read replica](replicas.md). The two flags are mutually exclusive.

### run

Run starts a continuous data stream from the configured source to the configured target.

```bash
pgstream run [flags]
```

**Description:**
The `run` command is the main operation mode for pgstream. It:

- Establishes a connection to the source database
- Connects to the existing replication slot (created by `init`)
- Continuously reads WAL events from the replication stream
- Processes and transforms data according to configuration
- Streams changes to configured targets (Kafka, PostgreSQL, Elasticsearch, OpenSearch)
- Runs continuously until interrupted (Ctrl+C) or receives a termination signal
- Gracefully shuts down on SIGTERM/SIGINT
- Resumes from the last confirmed WAL position

**Prerequisites:**

- Database must be initialized with `pgstream init`
- Replication slot must exist and be available
- Target systems must be accessible and properly configured
- Source database must have logical replication enabled

**Flags:**

- `--source` - Source type. One of postgres, kafka
- `--source-url` - Source URL
- `--target` - Target type. One of postgres, opensearch, elasticsearch, kafka
- `--target-url` - Target URL
- `--replication-slot` - Name of the postgres replication slot for pgstream to connect to
- `--snapshot-tables` - List of tables to snapshot if initial snapshot is required, in the format `<schema>.<table>`. If not specified, the schema `public` will be assumed. Wildcards are supported
- `--reset` - Whether to reset the target before snapshotting (only for postgres target). ⚠️ Destructive: the target objects are dropped before the table data is copied, so a snapshot that fails afterwards leaves the target partially rebuilt with the previous contents gone. See [resetting the target](snapshots.md#️-resetting-the-target-destroys-it-before-the-new-data-lands)
- `--profile` - Whether to expose a /debug/pprof endpoint on localhost:6060
- `--init` - Whether to initialize pgstream before starting replication
- `--dump-file` - File where the pg_dump output will be written if initial snapshot is enabled when using pgdump/restore
- `--data-only` - When used with `--snapshot-tables`, skip schema restore and only snapshot data. Use this when the schema is already present on the target. Defaults to `false`
- `--with-injector` - Whether to enable the injection of pgstream metadata to the WAL events. Required for search targets (OpenSearch/Elasticsearch)

**Examples:**

```bash
pgstream run --source postgres --source-url <source-postgres-url> --target postgres --target-url <target-postgres-url> --init
pgstream run --source postgres --source-url <source-postgres-url> --target postgres --target-url <target-postgres-url> --snapshot-tables <schema.table> --reset
pgstream run --source kafka --source-url <kafka-url> --target elasticsearch --target-url <elasticsearch-url>
pgstream run --source postgres --source-url <postgres-url> --target kafka --target-url <kafka-url>
pgstream run --config config.yaml --log-level info
pgstream run --config config.env
```

**Output Files (when `--profile` is enabled):**

- `cpu.prof` - CPU profiling data for performance analysis
- `mem.prof` - Memory allocation profiling data

### snapshot

Snapshot performs a one-time data snapshot of a PostgreSQL database. For continuous replication or combined snapshot+replication, use the `run` command with `--snapshot-tables` flag.

```bash
pgstream snapshot [flags]
```

**Description:**
The `snapshot` command creates a point-in-time copy of database tables. It:

- Connects to the source PostgreSQL database
- Reads all existing data from specified tables/schemas
- Transforms and streams the data to configured targets
- Exits after completing the snapshot operation

**Prerequisites:**

- Source PostgreSQL database must be accessible
- Target system must be accessible and properly configured
- User must have SELECT privileges on tables to be snapshotted
- For PostgreSQL targets: user must have write privileges

**Flags:**

- `--postgres-url` - Source postgres database to perform the snapshot from
- `--target` - Target type. One of postgres, opensearch, elasticsearch, kafka
- `--target-url` - Target URL
- `--tables` - List of tables to snapshot, in the format `<schema>.<table>`. If not specified, the schema `public` will be assumed. Wildcards are supported
- `--reset` - Whether to reset the target before snapshotting (only for postgres target). ⚠️ Destructive: the target objects are dropped before the table data is copied, so a snapshot that fails afterwards leaves the target partially rebuilt with the previous contents gone. See [resetting the target](snapshots.md#️-resetting-the-target-destroys-it-before-the-new-data-lands)
- `--profile` - Whether to produce CPU and memory profile files, as well as exposing a /debug/pprof endpoint on localhost:6060
- `--dump-file` - File where the pg_dump output will be written

**Examples:**

```bash
# Snapshot specific tables from a PostgreSQL database to a target PostgreSQL database
pgstream snapshot --postgres-url <postgres-url> --target postgres --target-url <target-url> --tables <schema.table> --reset
# Snapshot using a YAML configuration file (requires source.postgres.mode: 'snapshot')
pgstream snapshot --config config.yaml --log-level info
# Snapshot using an environment configuration file
pgstream snapshot --config config.env
```

**Use Cases:**

- Bulk data export for analytics
- Creating test datasets
- Backfilling data after system setup

**Output Files (when `--profile` is enabled):**

- `cpu.prof` - CPU profiling data for performance analysis
- `mem.prof` - Memory allocation profiling data

### anonymize

⚠️ This command is experimental.

Anonymize applies transformation rules to rows that are already in a PostgreSQL target.

```bash
pgstream anonymize --config <config-file> --columns <schema.table.column> [flags]
```

**Description:**
Use the `anonymize` command when you add a transformation rule for a column after pgstream copied the column to the target. The command does not snapshot the database again. It:

- Reads the rows of each table from the target, in primary key order, in batches
- Transforms the values of the given columns with the rules in the configuration file
- Writes the transformed values back to the same rows of the target
- Records its progress in the `pgstream.anonymize_progress` table of the target, in the same transaction as each batch

The tables, columns and indexes of the target stay available while the command runs.

**Prerequisites:**

- The target must be PostgreSQL
- Each column must have a transformation rule in the configuration file
- Each table must have a primary key
- For a partitioned table, configure the column on the partitioned table. The command anonymizes the rows of all its partitions. The command stops with an error if the same column is also listed for one of its partitions, or if one of its partitions, at any level, ends up with a different transformation rule for the column. A partition without a rule for the column uses the rule of its partitioned table, so it does not cause an error
- pgstream must be stopped. The command takes the target write lock in exclusive mode, and makes sure that the replication slot is not in use. See [Anonymizing existing rows](transformers.md#anonymizing-existing-rows)

**Flags:**

- `--columns` - List of columns to anonymize, in the format `<schema>.<table>.<column>`. If the schema is not specified, the public schema is used. Each column must have a transformation rule in the configuration
- `--batch-size` - Number of rows to read, transform and write in each transaction. The default is 1000
- `--skip-replication-check` - Do not check that the replication slot is not in use. Use only when you are sure that pgstream is stopped

**Examples:**

```bash
# Anonymize the email column of the users table with the rule in the configuration file
pgstream anonymize --config config.yaml --columns public.users.email
# Anonymize more than one column
pgstream anonymize --config config.yaml --columns public.users.email,public.users.phone,public.orders.address
```

For the complete procedure, see [Anonymizing existing rows](transformers.md#anonymizing-existing-rows).

### status

Checks the status of pgstream initialisation and provided configuration.

```bash
pgstream status [flags]
```

**Description:**
The `status` command provides information about:

- Replication slot status
- Internal pgstream schema and objects status
- Overall streaming infrastructure health
- Configuration validation results

**Prerequisites:**

- Access to the source PostgreSQL database
- Replication slot should exist

**Flags:**

- `--postgres-url` - Source postgres URL where pgstream has been initialised
- `--replication-slot` - Name of the postgres replication slot created by pgstream on the source url
- `--json` - Output the status in JSON format

**Examples:**

```bash
pgstream status -c pg2pg.env
pgstream status --postgres-url <postgres-url> --replication-slot <replication-slot-name>
pgstream status -c pg2pg.yaml --json
```

**Sample Output:**

```
✅ SUCCESS  pgstream status check encountered no issues
Initialisation status:
 - Pgstream schema exists: true
 - Pgstream schema_log table exists: true
 - Migration current version: 8
 - Migration status: success
 - Replication slot name: pgstream_postgres_slot
 - Replication slot plugin: wal2json
 - Replication slot database: postgres
Config status:
 - Valid: true
Transformation rules status:
 - Valid: true
Source status:
 - Reachable: true
```

### validate

Validate different parts of the pgstream configuration.

```bash
pgstream validate <subcommand> [flags]
```

**Description:**
The `validate` command allows you to validate specific aspects of your pgstream configuration before running it. It currently supports validating transformation rules.

#### validate rules

Validates transformation rules against the provided Postgres database schema.

```bash
pgstream validate rules [flags]
```

**Description:**
The `validate rules` command checks your transformation rules for:

- Column existence and type compatibility
- Table and schema references
- Rule syntax and structure
- Compatibility with the source database schema
- Overall validity before applying them in production

**Prerequisites:**

- Access to the source PostgreSQL database
- Transformation rules defined in configuration or separate rules file

**Flags:**

- `--postgres-url` - Source postgres URL to validate the rules against
- `--rules-file`, `-f` - Path to a YAML file containing the transformation rules to validate
- `--json` - Output the validation status in JSON format

**Examples:**

```bash
pgstream validate rules -c pg2pg.env
pgstream validate rules --postgres-url <postgres-url> --rules-file rules.yaml
pgstream validate rules -c pg2pg.yaml --json
```

**Sample Output:**

```
✅ SUCCESS  transformation rules are valid
Transformation rules status:
 - Valid: true
 - Errors: []
```

**Use Cases:**

- Pre-deployment validation of transformation rules
- Testing rule changes against production schema
- CI/CD pipeline integration for rule validation
- Debugging transformation rule issues

### destroy

It destroys any pgstream setup, removing the replication slot and all the relevant tables/functions/triggers, along with the internal pgstream schema.

```bash
pgstream destroy [flags]
```

**Description:**
The `destroy` command cleans up all resources created by `pgstream init`:

- Drops the replication slot
- Removes the internal pgstream schema and all its objects
- Removes all pgstream-related functions and triggers
- **⚠️ Warning:** This is destructive and will lose replication position

**Prerequisites:**

- Access to the source PostgreSQL database
- User must have privileges to drop schemas, functions, and replication slots
- pgstream should be initialized (objects should exist to be destroyed)

**Flags:**

- `--postgres-url` - Source postgres URL where pgstream destroy will be run
- `--replication-slot` - Name of the postgres replication slot to be deleted by pgstream from the source url
- `--with-injector` - Whether to also destroy the injector related database objects
- `--migrations-only` - Whether to only revert the database migrations without dropping the replication slot
- `--slot-only` - Whether to only drop the replication slot, leaving the pgstream schema and migrations in place
- `--force` - Whether to revert the database migrations even when a previous migration run did not complete and left them in a dirty state

**Examples:**

```bash
pgstream destroy --postgres-url <source-postgres-url> --replication-slot <replication-slot-name>
pgstream destroy -c config.yaml
pgstream destroy -c config.env
pgstream destroy -c config.yaml --migrations-only
pgstream destroy --postgres-url <postgres-url> --slot-only
pgstream destroy -c config.yaml --force
```

**Note:** The `--migrations-only` flag reverts only the database migrations (removing the pgstream schema, tables, functions, and triggers) without dropping the pgstream schema (with any tables that it might contain, such as the snapshot recorder), or dropping the replication slot. This is useful for minimal downtime migrations where you want to preserve the replication slot position.

**Note:** The `--slot-only` flag is the complement: it drops only the replication slot and leaves the pgstream schema and the `emit_ddl` event trigger in place. Use it to remove a slot that is no longer consumed — an unused logical slot pins WAL indefinitely — without disturbing DDL replication for anything still streaming. The two flags are mutually exclusive.

**Note:** The `--force` flag recovers from a failed migration. When a migration fails, for example because the database role does not have the necessary privileges, pgstream records the migration version as dirty. Then `destroy` stops with the error `dirty migration version`. With `--force`, `destroy` clears the dirty state and reverts all the migrations. It does not try to find the migration that failed. Use `--force` together with `--migrations-only` or without it. You cannot use `--force` with `--slot-only`, because `--slot-only` does not revert migrations.

**⚠️ Important Notes:**

- Without `--migrations-only`:
  - It will drop the replication slot and you will lose the current replication position
  - It will drop the pgstream schema along with any tables within it (such as the snapshot recorder table)
- With `--migrations-only`:
  - The replication slot is preserved, allowing you to maintain replication position across migrations
  - The pgstream schema is preserved, allowing non migration tables to remain
- This will stop any running pgstream instances using these resources
- All pgstream tracking data will be permanently removed
- You can recreate resources later with `pgstream init`

### version

Displays version information for pgstream.

```bash
pgstream version
```

**Description:**
Shows the current version of the pgstream binary.

**Example:**

```bash
$ pgstream version
pgstream version v0.8.1
```

## Configuration

pgstream uses YAML or .env configuration files. The configuration can be specified via:

1. **Command-line flag:** `--config /path/to/config.yaml` or `-c /path/to/config.env`
2. **Environment variable:** `PGSTREAM_CONFIG=/path/to/config.yaml`

For more information about the configuration options, check out the [configuration documentation](configuration.md).

## Examples

### Complete Setup Workflow

```bash
# Start continuous streaming with initial snapshot and initialization step
pgstream run --source postgres --source-url "postgres://user:pass@localhost:5432/source_db" --target postgres --target-url "postgres://user:pass@localhost:5432/target_db" --replication-slot "pgstream_slot" --snapshot-tables "public.*" --init
```

### Configuration File Workflow

```bash
# 1. Create configuration file
cat > config.yaml <<EOF
source:
  postgres:
    url: "postgres://user:pass@localhost:5432/source_db"
    replication:
      replication_slot: "pgstream_slot"

target:
  postgres:
    url: "postgres://user:pass@localhost:5432/target_db"
EOF

# 2. Initialize with config file
pgstream init -c config.yaml

# 3. Check status
pgstream status -c config.yaml

# 4. Start streaming
pgstream run -c config.yaml
```

### Development with Profiling

```bash
# Run snapshot with profiling enabled
pgstream snapshot -c config.yaml --profile

# Run continuous streaming with profiling
pgstream run -c config.yaml --profile

# In another terminal, analyze performance
go tool pprof http://localhost:6060/debug/pprof/profile
go tool pprof http://localhost:6060/debug/pprof/heap
```

### Multi-target Streaming

```bash
# Stream to Kafka
pgstream run --source postgres --source-url "postgres://user:pass@localhost:5432/source_db" --target kafka --target-url "localhost:9092" --replication-slot "pgstream_slot"

# Stream from Kafka to Elasticsearch
pgstream run --source kafka --source-url "localhost:9092" --target elasticsearch --target-url "http://localhost:9200" --replication-slot "pgstream_slot"

# Stream from Kafka to OpenSearch
pgstream run --source kafka --source-url "localhost:9092" --target opensearch --target-url "http://localhost:9200" --replication-slot "pgstream_slot"
```

### Environment Variable Configuration

```bash
# Set environment variables
export PGSTREAM_POSTGRES_LISTENER_URL="postgres://user:pass@localhost:5432/source_db"
export PGSTREAM_POSTGRES_REPLICATION_SLOT_NAME="pgstream_slot"
export PGSTREAM_LOG_LEVEL="info"
export PGSTREAM_LOG_FORMAT="json"

# Run with environment configuration
pgstream init
pgstream status
pgstream run --source postgres --target kafka --target-url "localhost:9092"
```

## Troubleshooting

### Common Issues

**1. Initialization Failures**

```bash
# Check PostgreSQL configuration
psql "postgres://user:password@host:port/database" -c "SHOW wal_level;"
psql "postgres://user:password@host:port/database" -c "SHOW max_replication_slots;"

# Verify permissions
psql "postgres://user:password@host:port/database" -c "SELECT rolreplication FROM pg_roles WHERE rolname = 'your_user';"
```

**2. Replication Slot Conflicts**

```bash
# Check existing slots
pgstream status --postgres-url "postgres://user:pass@host:port/db" --replication-slot "slot_name"

# Remove conflicting slot if necessary
pgstream destroy --postgres-url "postgres://user:pass@host:port/db" --replication-slot "slot_name"
```

**3. Status Check Issues**

```bash
# Get JSON output for detailed debugging
pgstream status -c config.yaml --json

# Check specific postgres URL and slot
pgstream status --postgres-url "postgres://user:pass@host:port/db" --replication-slot "slot_name"
```

### Command-specific Troubleshooting

**Init Command:**

```bash
# Debug with verbose logging
pgstream init --postgres-url "postgres://user:pass@host:port/db" --replication-slot "slot_name" --log-level debug
```

**Run Command:**

```bash
# Start with initialization if needed
pgstream run -c config.yaml --init

# Run with initial snapshot
pgstream run -c config.yaml --snapshot-tables "public.users,public.orders"
```

**Snapshot Command:**

```bash
# Snapshot with schema reset (postgres target only)
pgstream snapshot -c config.yaml --reset

# Snapshot with profiling and custom dump file
pgstream snapshot -c config.yaml --profile --dump-file custom_dump.sql
```

### Best Practices

- Use `run` with the `--init` flag to ensure pgstream can properly replicate schema changes
- `snapshot` only requires read access on your Postgres source, so it's a good alternative for non invasive syncs
- If you need a snapshot and replication, use `run` with initial snapshot to prevent data loss
- Use the `status` command to validate your transformer configuration and your pgstream replication setup
- Use `destroy` carefully, since it will remove everything used by pgstream, including the replication slot

### Getting Help

For immediate help with any command:

```bash
pgstream --help
pgstream init --help
pgstream run --help
pgstream snapshot --help
pgstream status --help
pgstream destroy --help
```

- **GitHub Issues**: [https://github.com/xataio/pgstream/issues](https://github.com/xataio/pgstream/issues)
- **Documentation**: [https://github.com/xataio/pgstream/docs](https://github.com/xataio/pgstream/docs)
