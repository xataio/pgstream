// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"context"
	"errors"
	"fmt"

	"github.com/xataio/pgstream/pkg/kafka"
	kafkainstrumentation "github.com/xataio/pgstream/pkg/kafka/instrumentation"
	loglib "github.com/xataio/pgstream/pkg/log"
	"github.com/xataio/pgstream/pkg/otel"
	"github.com/xataio/pgstream/pkg/wal/checkpointer"
	kafkacheckpoint "github.com/xataio/pgstream/pkg/wal/checkpointer/kafka"
	pgcheckpoint "github.com/xataio/pgstream/pkg/wal/checkpointer/postgres"
	"github.com/xataio/pgstream/pkg/wal/listener"
	kafkalistener "github.com/xataio/pgstream/pkg/wal/listener/kafka"
	pglistener "github.com/xataio/pgstream/pkg/wal/listener/postgres"
	snapshotbuilder "github.com/xataio/pgstream/pkg/wal/listener/snapshot/builder"
	"github.com/xataio/pgstream/pkg/wal/processor/transaction"
	"github.com/xataio/pgstream/pkg/wal/replication"
	replicationinstrumentation "github.com/xataio/pgstream/pkg/wal/replication/instrumentation"
	pgreplication "github.com/xataio/pgstream/pkg/wal/replication/postgres"
	replicationretrier "github.com/xataio/pgstream/pkg/wal/replication/retrier"

	"golang.org/x/sync/errgroup"
)

// Run will run the configured pgstream processes. This call is blocking.
// Pass WithPhaseTracker to expose snapshot/replication phase via /status and metrics.
func Run(ctx context.Context, logger loglib.Logger, config *Config, init bool, instrumentation *otel.Instrumentation, opts ...InitOption) error {
	if err := config.IsValid(); err != nil {
		return fmt.Errorf("incompatible configuration: %w", err)
	}

	initConfig := config.GetInitConfig(opts...)
	phaseTracker := initConfig.PhaseTracker

	if err := registerPhaseMetric(instrumentation, phaseTracker); err != nil {
		return fmt.Errorf("registering pipeline phase metric: %w", err)
	}

	// hold the target write lock first, so that pgstream does not start while
	// pgstream anonymize runs on the target
	ctx, releaseTargetLock, err := holdTargetWriteLock(ctx, logger, config)
	if err != nil {
		return err
	}
	defer releaseTargetLock()

	if init {
		if err := Init(ctx, initConfig); err != nil {
			return err
		}
	}

	eg, ctx := errgroup.WithContext(ctx)

	var replicationHandler replication.Handler
	if config.Listener.Postgres != nil && config.Listener.Postgres.Replication.PostgresURL != "" {
		var err error
		replicationHandler, err = pgreplication.NewHandler(ctx,
			config.Listener.Postgres.Replication,
			pgreplication.WithLogger(logger))
		if err != nil {
			return fmt.Errorf("error setting up postgres replication handler: %w", err)
		}
		defer replicationHandler.Close()
		// if retries are not explicitly disabled, wrap the replication handler
		// with a retrier, which will apply default retry policy if none is set
		if !config.Listener.Postgres.RetryPolicy.DisableRetries {
			// add retry layer to the replication handler
			replicationHandler = replicationretrier.NewHandler(
				replicationHandler,
				config.Listener.Postgres.RetryPolicy,
				replicationretrier.WithLogger(logger))
		}
	}

	if replicationHandler != nil && instrumentation.IsEnabled() {
		var err error
		replicationHandler, err = replicationinstrumentation.NewHandler(replicationHandler, instrumentation)
		if err != nil {
			return err
		}
	}

	var kafkaReader kafka.MessageReader
	if config.Listener.Kafka != nil {
		var err error
		kafkaReader, err = kafka.NewReader(config.Listener.Kafka.Reader, logger)
		if err != nil {
			return fmt.Errorf("error setting up kafka reader: %w", err)
		}
		defer kafkaReader.Close()
	}

	if kafkaReader != nil && instrumentation.IsEnabled() {
		var err error
		kafkaReader, err = kafkainstrumentation.NewReader(kafkaReader, instrumentation)
		if err != nil {
			return err
		}
	}

	// Checkpointer

	var checkpoint checkpointer.Checkpoint
	switch {
	case config.Listener.Kafka != nil:
		kafkaCheckpointer, err := kafkacheckpoint.New(ctx,
			config.Listener.Kafka.Checkpointer,
			kafkaReader,
			kafkacheckpoint.WithLogger(logger))
		if err != nil {
			return fmt.Errorf("error setting up kafka checkpointer:%w", err)
		}
		defer kafkaCheckpointer.Close()
		checkpoint = kafkaCheckpointer.CommitOffsets

	case config.Listener.Postgres != nil:
		pgCheckpointer := pgcheckpoint.New(replicationHandler)
		defer pgCheckpointer.Close()
		checkpoint = pgCheckpointer.SyncLSN
	}

	// Processor

	// PostgreSQL transaction records are tracked independently of target batch
	// boundaries. Targets acknowledge ephemeral entry tokens; the tracker invokes
	// the real source checkpointer only for the contiguous prefix of fully
	// acknowledged transactions.
	replicationCheckpoint := checkpoint
	var transactionTracker *transaction.Tracker
	if config.Listener.Postgres != nil {
		transactionTracker = transaction.NewTracker(checkpoint)
		replicationCheckpoint = transactionTracker.Checkpoint
	}

	replicationChain, closer, err := newProcessor(ctx, logger, config, replicationCheckpoint, processorTypeReplication, instrumentation,
		withTransactionTracker(transactionTracker))
	defer closer()
	if err != nil {
		return err
	}

	// Listener

	var listener listener.Listener
	switch {
	case config.Listener.Postgres != nil:
		logger.Info("postgres listener configured")
		opts := []pglistener.Option{
			pglistener.WithLogger(logger),
			pglistener.WithPhaseTracker(phaseTracker),
		}
		if config.Listener.Postgres.Snapshot != nil {
			logger.Info("initial snapshot enabled")
			// use a dedicated processor for the snapshot phase, to be able to
			// close it and make sure the snapshot is complete before starting
			// to process the WAL replication events.
			snapshotChain, snapshotCloser, err := newProcessor(ctx, logger, config, checkpoint, processorTypeSnapshot, instrumentation)
			defer snapshotCloser()
			if err != nil {
				return fmt.Errorf("error creating snapshot processor: %w", err)
			}

			config.applySnapshotRawJSONValues()
			snapshotGenerator, err := snapshotbuilder.NewSnapshotGenerator(
				ctx,
				config.Listener.Postgres.Snapshot,
				snapshotChain.processor,
				logger,
				instrumentation,
				config.restoreConflictTargetsBeforeData())
			if err != nil {
				return err
			}
			defer snapshotGenerator.Close()
			opts = append(opts, pglistener.WithInitialSnapshot(snapshotGenerator))
		}

		listener = pglistener.New(
			replicationHandler,
			replicationChain.processor.ProcessWALEvent,
			opts...)
	case config.Listener.Kafka != nil:
		logger.Info("kafka listener configured")
		listener, err = kafkalistener.NewWALReader(
			kafkaReader,
			replicationChain.processor.ProcessWALEvent,
			kafkalistener.WithLogger(logger),
			kafkalistener.WithPhaseTracker(phaseTracker))
		if err != nil {
			return err
		}
	default:
		return errors.New("no supported listener found")
	}
	defer listener.Close()

	eg.Go(func() error {
		defer logger.Info("stopping listener...")
		logger.Info("starting listener...")
		return listener.Listen(ctx)
	})

	waitErr := eg.Wait()
	// a lost target write lock cancels the pipeline, so it is the error to
	// report
	if err := releaseTargetLock(); err != nil {
		return err
	}
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		return waitErr
	}

	return nil
}

var noopCloser func() error = func() error {
	return nil
}

type newProcessorConfig struct {
	transactionTracker *transaction.Tracker
}

type newProcessorOption func(*newProcessorConfig)

func withTransactionTracker(tracker *transaction.Tracker) newProcessorOption {
	return func(config *newProcessorConfig) {
		config.transactionTracker = tracker
	}
}

func newProcessor(ctx context.Context, logger loglib.Logger, config *Config, checkpoint checkpointer.Checkpoint, processorType processorType, instrumentation *otel.Instrumentation, opts ...newProcessorOption) (*processorChain, closerFn, error) {
	processorConfig := &newProcessorConfig{}
	for _, opt := range opts {
		opt(processorConfig)
	}

	target, err := buildProcessor(ctx, logger, &config.Processor, checkpoint, processorType, instrumentation)
	if err != nil {
		return nil, noopCloser, err
	}
	if processorType == processorTypeReplication && processorConfig.transactionTracker != nil {
		target = transaction.NewProcessor(target, processorConfig.transactionTracker)
	}
	chain, closer, err := addProcessorModifiers(ctx, config, logger, target, instrumentation)
	if err != nil {
		// the target writer already holds a pool
		if closeErr := target.Close(); closeErr != nil {
			logger.Error(closeErr, "closing target writer after processor modifier setup failed")
		}
		return nil, noopCloser, err
	}

	var closerAgg closerAggregator
	closerAgg.addCloserFn(closer)
	closerAgg.addCloserFn(chain.processor.Close)

	return chain, closerAgg.close, nil
}
