// SPDX-License-Identifier: Apache-2.0

package migrator

import (
	"errors"
	"fmt"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/source"
	bindata "github.com/golang-migrate/migrate/v4/source/go_bindata"
	pgcoremigrations "github.com/xataio/pgstream/migrations/postgres/core"
	pginjectormigrations "github.com/xataio/pgstream/migrations/postgres/injector"
)

type Migrator struct {
	migrators []*migrate.Migrate
	assets    []*MigrationAssets
	// latestVersions holds the highest migration version of each assets set,
	// in the same order as migrators.
	latestVersions []uint
}

type MigrationAssets struct {
	AssetNames []string
	AssetFn    func(name string) ([]byte, error)
	TableName  string
}

type MigrationStatus struct {
	TableName              string
	Version                uint
	Dirty                  bool
	ExpectedMigrationCount uint
}

var (
	ErrNoChange         = errors.New("no change")
	ErrNoAssetsProvided = errors.New("no migration assets provided")
	ErrNoMigration      = errors.New("no migration found")
	// ErrDirty is returned when a previous migration run did not complete, so
	// the recorded version does not reliably describe the database state.
	ErrDirty = errors.New("dirty migration version")
)

// NewPGMigrator creates a new Migrator instance for the provided Postgres URL
// and migration assets. The provided assets will be used to create separate
// migrators, each managing its own schema_migrations table under the pgstream
// schema. They will be applied in the order they are provided.
func NewPGMigrator(pgURL string, migrationAssets []*MigrationAssets) (*Migrator, error) {
	if len(migrationAssets) == 0 {
		return nil, ErrNoAssetsProvided
	}

	migrators := make([]*migrate.Migrate, 0, len(migrationAssets))
	latestVersions := make([]uint, 0, len(migrationAssets))
	for _, assets := range migrationAssets {
		latest, err := latestVersion(assets.AssetNames)
		if err != nil {
			return nil, err
		}

		src := bindata.Resource(assets.AssetNames, assets.AssetFn)
		d, err := bindata.WithInstance(src)
		if err != nil {
			return nil, err
		}

		// Use x-migrations-table-quoted parameter to specify schema-qualified table name
		// The value 1 means the table name should be used as-is with proper quoting
		// This ensures the migrate library uses pgstream.schema_migrations,
		// preventing issues when the search path is not honored by the provider
		// URL-encode the double quotes as %22
		var url string
		if strings.Contains(pgURL, "?") {
			url = pgURL + `&x-migrations-table=%22pgstream%22.%22` + assets.TableName + `%22&x-migrations-table-quoted=1`
		} else {
			url = pgURL + `?x-migrations-table=%22pgstream%22.%22` + assets.TableName + `%22&x-migrations-table-quoted=1`
		}

		m, err := migrate.NewWithSourceInstance("go-bindata", d, url)
		if err != nil {
			return nil, err
		}
		migrators = append(migrators, m)
		latestVersions = append(latestVersions, latest)
	}

	return &Migrator{migrators: migrators, assets: migrationAssets, latestVersions: latestVersions}, nil
}

// Up will apply all the migrations provided in the migration assets.
func (m *Migrator) Up() error {
	for _, migrator := range m.migrators {
		if err := migrator.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return mapError(err)
		}
	}
	return nil
}

// Down will revert the migrations provided in the migration assets. They will
// be reverted in reverse order.
func (m *Migrator) Down() error {
	for i := len(m.migrators) - 1; i >= 0; i-- {
		migrator := m.migrators[i]
		if err := migrator.Down(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return mapError(err)
		}
	}
	return nil
}

// ForceDirtyToLatest clears the dirty state of every migration table that has
// one, by forcing its version to the latest available migration. A following
// Down then runs every down migration, which reverts the database whichever
// migration failed. This relies on all down migrations tolerating objects that
// do not exist. It returns the names of the tables that were forced.
func (m *Migrator) ForceDirtyToLatest() ([]string, error) {
	var forced []string
	for i, migrator := range m.migrators {
		_, dirty, err := migrator.Version()
		if err != nil {
			if errors.Is(err, migrate.ErrNilVersion) {
				continue
			}
			return forced, fmt.Errorf("getting migration version: %w", mapError(err))
		}
		if !dirty {
			continue
		}
		if err := migrator.Force(int(m.latestVersions[i])); err != nil {
			return forced, fmt.Errorf("forcing migration version for %s: %w", m.assets[i].TableName, err)
		}
		forced = append(forced, m.assets[i].TableName)
	}
	return forced, nil
}

func (m *Migrator) Close() {
	for _, migrator := range m.migrators {
		_, _ = migrator.Close()
	}
}

func (m *Migrator) Status() ([]MigrationStatus, error) {
	statuses := make([]MigrationStatus, 0, len(m.migrators))
	for i, migrator := range m.migrators {
		version, dirty, err := migrator.Version()
		if err != nil {
			if errors.Is(err, migrate.ErrNilVersion) {
				statuses = append(statuses, MigrationStatus{
					TableName: m.assets[i].TableName,
					Version:   0,
					Dirty:     false,
					// each migration has an up and down file
					ExpectedMigrationCount: uint(len(m.assets[i].AssetNames) / 2),
				})
				continue
			}
			return nil, fmt.Errorf("getting migration version: %w", mapError(err))
		}

		statuses = append(statuses, MigrationStatus{
			TableName: m.assets[i].TableName,
			Version:   version,
			Dirty:     dirty,
			// each migration has an up and down file
			ExpectedMigrationCount: uint(len(m.assets[i].AssetNames) / 2),
		})
	}

	return statuses, nil
}

func GetInjectorMigrationAssets() *MigrationAssets {
	return &MigrationAssets{
		AssetNames: pginjectormigrations.AssetNames(),
		AssetFn:    pginjectormigrations.Asset,
		TableName:  "schema_migrations_injector",
	}
}

func GetCoreMigrationAssets() *MigrationAssets {
	return &MigrationAssets{
		AssetNames: pgcoremigrations.AssetNames(),
		AssetFn:    pgcoremigrations.Asset,
		TableName:  "schema_migrations_core",
	}
}

func latestVersion(assetNames []string) (uint, error) {
	var latest uint
	for _, name := range assetNames {
		migration, err := source.Parse(name)
		if err != nil {
			return 0, fmt.Errorf("parsing migration asset name %q: %w", name, err)
		}
		latest = max(latest, migration.Version)
	}
	return latest, nil
}

func mapError(err error) error {
	var dirtyErr migrate.ErrDirty
	if errors.As(err, &dirtyErr) {
		return fmt.Errorf("%w %d", ErrDirty, dirtyErr.Version)
	}
	if errors.Is(err, migrate.ErrNilVersion) {
		return ErrNoMigration
	}
	if errors.Is(err, migrate.ErrNoChange) {
		return ErrNoChange
	}
	return err
}
