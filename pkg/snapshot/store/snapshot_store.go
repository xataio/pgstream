// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/xataio/pgstream/pkg/snapshot"
)

type Store interface {
	CreateSnapshotRequest(context.Context, *snapshot.Request) error
	UpdateSnapshotRequest(context.Context, *snapshot.Request) error
	GetSnapshotRequestsByStatus(ctx context.Context, status snapshot.Status) ([]*snapshot.Request, error)
	GetSnapshotRequestsBySchema(ctx context.Context, schema string) ([]*snapshot.Request, error)
	Close() error
}

const (
	SchemaName = "pgstream"
	TableName  = "snapshot_requests"
)

var (
	ErrRequestOpen = fmt.Errorf("another pgstream process has an open request for the same tables in %s.%s. "+
		"Wait until that process completes the snapshot, or stop it, and try again", SchemaName, TableName)
	ErrRequestInterrupted = errors.New("another pgstream process marked the request as interrupted")
)
