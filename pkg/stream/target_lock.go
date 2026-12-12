// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	pglib "github.com/xataio/pgstream/internal/postgres"
	loglib "github.com/xataio/pgstream/pkg/log"
)

// ErrTargetAnonymizing is returned when pgstream anonymize runs on the postgres
// target, so no other process can write to it.
var ErrTargetAnonymizing = errors.New("pgstream anonymize is running on the target database. Wait until it completes before you start pgstream")

// targetLockCheckInterval is how often the session of the target write lock is
// checked.
var targetLockCheckInterval = 10 * time.Second

const invalidCatalogNameCode = "3D000"

// holdTargetWriteLock takes the target write lock in shared mode when the
// target is postgres, and holds it until the release function is called. A
// session that holds the lock in shared mode keeps pgstream anonymize from
// starting on the target, and pgstream anonymize keeps the lock from being
// taken.
//
// The returned context is cancelled when the lock is lost and pgstream
// anonymize takes it. The release function stops the lock watcher, releases
// the lock and returns ErrTargetAnonymizing if the lock was lost that way. It
// can be called more than once.
func holdTargetWriteLock(ctx context.Context, logger loglib.Logger, config *Config) (context.Context, func() error, error) {
	noopRelease := func() error { return nil }
	if config.Processor.Postgres == nil || config.Processor.Postgres.BatchWriter.URL == "" {
		return ctx, noopRelease, nil
	}

	lock, err := pglib.AcquireTargetWriteLock(ctx, config.Processor.Postgres.BatchWriter.URL, false)
	switch {
	case errors.Is(err, pglib.ErrTargetWriteLockHeld):
		return ctx, noopRelease, ErrTargetAnonymizing
	case isDatabaseNotFound(err):
		// the snapshot creates the target database. Nothing can be
		// anonymizing a database that does not exist yet.
		logger.Debug("the target database does not exist yet, the target write lock is not taken")
		return ctx, noopRelease, nil
	case err != nil:
		return ctx, noopRelease, fmt.Errorf("taking the target write lock: %w", err)
	}

	lockCtx, cancel := context.WithCancelCause(ctx)
	watchCtx, stopWatch := context.WithCancel(lockCtx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchTargetWriteLock(watchCtx, logger, lock, cancel)
	}()

	var once sync.Once
	var releaseErr error
	release := func() error {
		once.Do(func() {
			stopWatch()
			<-done
			if err := lock.Release(context.Background()); err != nil {
				logger.Warn(err, "releasing the target write lock")
			}
			if cause := context.Cause(lockCtx); errors.Is(cause, ErrTargetAnonymizing) {
				releaseErr = cause
			}
			cancel(nil)
		})
		return releaseErr
	}
	return lockCtx, release, nil
}

// watchTargetWriteLock checks the session of the lock at regular intervals. A
// lost session no longer holds the lock, so the watcher takes the lock again.
// If pgstream anonymize took the lock in the meantime, the watcher cancels the
// context with ErrTargetAnonymizing. If the target is not reachable, the
// watcher tries again at the next interval.
func watchTargetWriteLock(ctx context.Context, logger loglib.Logger, lock *pglib.TargetWriteLock, cancel context.CancelCauseFunc) {
	ticker := time.NewTicker(targetLockCheckInterval)
	defer ticker.Stop()
	held := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if held {
			err := lock.Check(ctx)
			if err == nil {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			logger.Warn(err, "lost the session of the target write lock, taking the lock again")
		}

		err := lock.Reacquire(ctx)
		switch {
		case err == nil:
			held = true
			logger.Info("took the target write lock again")
		case errors.Is(err, pglib.ErrTargetWriteLockHeld):
			logger.Error(ErrTargetAnonymizing, "the target write lock is lost")
			cancel(ErrTargetAnonymizing)
			return
		case ctx.Err() != nil:
			return
		default:
			held = false
			logger.Warn(err, "taking the target write lock again, retrying")
		}
	}
}

func isDatabaseNotFound(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == invalidCatalogNameCode
}
