// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// The key of the target write lock. It uses the two key form of the advisory
// lock functions, which does not conflict with the single bigint key form that
// applications use most. An advisory lock is local to a database, so the key is
// the same for every target.
const (
	targetWriteLockClassID int32 = 0x70677374 // "pgst"
	targetWriteLockObjID   int32 = 1
)

// ErrTargetWriteLockHeld is returned when the target write lock is held in a
// mode that conflicts with the requested mode.
var ErrTargetWriteLockHeld = errors.New("the target write lock is held by another process")

// TargetWriteLock is a session advisory lock on a target database. The
// processes that write the changes of the source to the target hold it in
// shared mode. A process that must be the only writer of the target, such as
// the anonymizer, holds it in exclusive mode.
//
// The lock belongs to the session of a dedicated connection. It is released
// when the connection closes, and also when the connection is lost. Session
// advisory locks do not work through a connection pooler in transaction mode.
type TargetWriteLock struct {
	url       string
	exclusive bool
	conn      *Conn
}

// AcquireTargetWriteLock opens a dedicated connection to the target database
// and takes the target write lock without waiting. It returns
// ErrTargetWriteLockHeld when another session holds the lock in a mode that
// conflicts.
func AcquireTargetWriteLock(ctx context.Context, url string, exclusive bool) (*TargetWriteLock, error) {
	l := &TargetWriteLock{url: url, exclusive: exclusive}
	if err := l.acquire(ctx); err != nil {
		return nil, err
	}
	return l, nil
}

// Check returns an error when the session that holds the lock is lost. A lost
// session no longer holds the lock.
func (l *TargetWriteLock) Check(ctx context.Context) error {
	if l.conn == nil {
		return errors.New("the target write lock session is closed")
	}
	return l.conn.Ping(ctx)
}

// Reacquire closes the session of the lock, if it is still open, and takes the
// lock again on a new session.
func (l *TargetWriteLock) Reacquire(ctx context.Context) error {
	// the old session is lost or about to be replaced, so its close error
	// does not matter
	_ = l.Release(ctx)
	return l.acquire(ctx)
}

// Release releases the lock by closing its session.
func (l *TargetWriteLock) Release(ctx context.Context) error {
	if l.conn == nil {
		return nil
	}
	err := l.conn.Close(ctx)
	l.conn = nil
	return err
}

func (l *TargetWriteLock) acquire(ctx context.Context) error {
	pgCfg, err := newConnPoolConfig(l.url)
	if err != nil {
		return err
	}
	pgConn, err := pgx.ConnectConfig(ctx, pgCfg.ConnConfig)
	if err != nil {
		return fmt.Errorf("failed to connect to postgres: %w", MapError(err))
	}
	conn := &Conn{conn: pgConn}

	lockFn := "pg_try_advisory_lock_shared"
	if l.exclusive {
		lockFn = "pg_try_advisory_lock"
	}

	var locked bool
	if err := conn.QueryRow(ctx, []any{&locked}, fmt.Sprintf("SELECT %s($1::int4, $2::int4)", lockFn), targetWriteLockClassID, targetWriteLockObjID); err != nil {
		conn.Close(ctx)
		return fmt.Errorf("taking the target write lock: %w", err)
	}
	if !locked {
		conn.Close(ctx)
		return ErrTargetWriteLockHeld
	}

	l.conn = conn
	return nil
}
