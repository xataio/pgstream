// SPDX-License-Identifier: Apache-2.0

package cmd

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/xataio/pgstream/cmd/config"
	"github.com/xataio/pgstream/internal/log/zerolog"
	loglib "github.com/xataio/pgstream/pkg/log"
	"github.com/xataio/pgstream/pkg/stream"
)

var anonymizeCmd = &cobra.Command{
	Use:   "anonymize",
	Short: "Anonymize applies transformation rules to rows that are already in a postgres target",
	Long: `Anonymize applies the transformation rules of the given columns to the rows that are already in the postgres target.
It reads the rows from the target, transforms the values, and writes them back to the target. Use it when you add a transformation rule for a column after the data is in the target.

Stop pgstream before you run this command, and start pgstream with the new transformation rules after the command completes. The replication slot keeps the changes that occur in the meantime, and pgstream transforms them with the new rules when it starts again.

The command records its progress in the pgstream.anonymize_progress table of the target. If the command stops, run it again with the same columns to continue. A column that is anonymized is not anonymized again.`,
	PreRunE: anonymizeFlagBinding,
	RunE:    withSignalWatcher(anonymize),
	Example: `  # Anonymize the email column of the users table with the rule in the configuration file
  pgstream anonymize --config config.yaml --columns public.users.email
  # Anonymize more than one column
  pgstream anonymize --config config.yaml --columns public.users.email,public.users.phone,public.orders.address`,
}

func anonymize(ctx context.Context) error {
	logger := zerolog.NewLogger(loggerConfigFromViper())
	zerolog.SetGlobalLogger(logger)
	watchLogLevelReloads(ctx, logger)

	streamConfig, err := config.ParseStreamConfig()
	if err != nil {
		return fmt.Errorf("parsing stream config: %w", err)
	}

	provider, err := newInstrumentationProvider()
	if err != nil {
		return err
	}
	defer provider.Close()

	stdLogger := zerolog.NewStdLogger(logger)
	results, err := stream.Anonymize(ctx, stdLogger, streamConfig, provider.NewInstrumentation("anonymize"), stream.AnonymizeOptions{
		Columns:              viper.GetStringSlice("anonymize.columns"),
		BatchSize:            viper.GetUint("anonymize.batch_size"),
		SkipReplicationCheck: viper.GetBool("anonymize.skip_replication_check"),
	})
	for _, result := range results {
		stdLogger.Info("anonymize result", loglib.Fields{
			"schema":          result.Schema,
			"table":           result.Table,
			"columns":         result.Columns,
			"skipped_columns": result.SkippedColumns,
			"rows_updated":    result.RowsUpdated,
		})
	}
	return err
}

func anonymizeFlagBinding(cmd *cobra.Command, _ []string) error {
	viper.BindPFlag("anonymize.columns", cmd.Flags().Lookup("columns"))
	viper.BindPFlag("anonymize.batch_size", cmd.Flags().Lookup("batch-size"))
	viper.BindPFlag("anonymize.skip_replication_check", cmd.Flags().Lookup("skip-replication-check"))
	return nil
}
