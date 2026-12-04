// SPDX-License-Identifier: Apache-2.0

package config

import (
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xataio/pgstream/pkg/wal/processor/batch"
)

func TestApplyPostgresBulkBatchDefaults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  batch.Config

		wantMaxBatchSize    int64
		wantMaxBatchBytes   int64
		wantMaxQueueBytes   int64
		wantSendConcurrency int
	}{
		{
			name: "all defaults - batch bytes split across default copy workers, queue sized to concurrency",
			cfg:  batch.Config{},

			wantMaxBatchSize:    defaultPostgresBulkBatchSize,
			wantMaxBatchBytes:   defaultPostgresBulkBatchBytes / defaultPostgresBulkCopyWorkers,
			wantMaxQueueBytes:   (defaultPostgresBulkBatchBytes / defaultPostgresBulkCopyWorkers) * (defaultPostgresBulkCopyWorkers + 1),
			wantSendConcurrency: defaultPostgresBulkCopyWorkers,
		},
		{
			name: "single copy worker - full batch bytes, queue left at default",
			cfg:  batch.Config{SendConcurrency: 1},

			wantMaxBatchSize:    defaultPostgresBulkBatchSize,
			wantMaxBatchBytes:   defaultPostgresBulkBatchBytes,
			wantMaxQueueBytes:   0, // left unset -> GetMaxQueueBytes falls back to the default at runtime
			wantSendConcurrency: 1,
		},
		{
			name: "explicit batch bytes - not split, queue still sized to concurrency",
			cfg:  batch.Config{MaxBatchBytes: 1024, SendConcurrency: 4},

			wantMaxBatchSize:    defaultPostgresBulkBatchSize,
			wantMaxBatchBytes:   1024,
			wantMaxQueueBytes:   1024 * (4 + 1),
			wantSendConcurrency: 4,
		},
		{
			name: "explicit queue bytes - left untouched",
			cfg:  batch.Config{MaxQueueBytes: 123456789, SendConcurrency: 8},

			wantMaxBatchSize:    defaultPostgresBulkBatchSize,
			wantMaxBatchBytes:   defaultPostgresBulkBatchBytes / 8,
			wantMaxQueueBytes:   123456789,
			wantSendConcurrency: 8,
		},
		{
			name: "explicit copy workers - batch bytes split accordingly",
			cfg:  batch.Config{SendConcurrency: 16},

			wantMaxBatchSize:    defaultPostgresBulkBatchSize,
			wantMaxBatchBytes:   defaultPostgresBulkBatchBytes / 16,
			wantMaxQueueBytes:   (defaultPostgresBulkBatchBytes / 16) * (16 + 1),
			wantSendConcurrency: 16,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := tc.cfg
			applyPostgresBulkBatchDefaults(&cfg)

			require.Equal(t, tc.wantMaxBatchSize, cfg.MaxBatchSize)
			require.Equal(t, tc.wantMaxBatchBytes, cfg.MaxBatchBytes)
			require.Equal(t, tc.wantMaxQueueBytes, cfg.MaxQueueBytes)
			require.Equal(t, tc.wantSendConcurrency, cfg.SendConcurrency)
			require.Equal(t, defaultPostgresBulkBatchTimeout, cfg.BatchTimeout)
		})
	}
}

func TestLoadFile_announcesConfigFileOnStderr(t *testing.T) {
	// not parallel: it replaces os.Stdout and os.Stderr
	stdout, stderr := captureOutput(t, func() {
		require.NoError(t, LoadFile("test/test_config.yaml"))
	})

	// stdout is reserved for command output, such as `status --json`
	require.Empty(t, stdout)
	require.Equal(t, "using config file: test/test_config.yaml\n", stderr)
}

func captureOutput(t *testing.T, fn func()) (string, string) {
	t.Helper()

	read := func(f **os.File) (func() string, func()) {
		r, w, err := os.Pipe()
		require.NoError(t, err)
		orig := *f
		*f = w
		done := make(chan string)
		go func() {
			b, _ := io.ReadAll(r)
			done <- string(b)
		}()
		restore := func() { *f = orig }
		return func() string {
			w.Close()
			restore()
			return <-done
		}, restore
	}

	stdout, restoreStdout := read(&os.Stdout)
	defer restoreStdout()
	stderr, restoreStderr := read(&os.Stderr)
	defer restoreStderr()

	fn()
	return stdout(), stderr()
}
