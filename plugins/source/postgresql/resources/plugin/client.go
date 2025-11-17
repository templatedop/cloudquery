package plugin

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/cloudquery/cloudquery/plugins/source/postgresql/v1/client"
	"github.com/cloudquery/cloudquery/plugins/source/postgresql/v1/resources/services"
	"github.com/cloudquery/plugin-sdk/v4/message"
	"github.com/cloudquery/plugin-sdk/v4/plugin"
	"github.com/cloudquery/plugin-sdk/v4/scheduler"
	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/cloudquery/plugin-sdk/v4/transformers"
	"github.com/rs/zerolog"
)

// PluginClient represents the plugin client implementation
type PluginClient struct {
	logger    zerolog.Logger
	options   plugin.NewClientOptions
	config    client.Spec
	tables    schema.Tables
	scheduler *scheduler.Scheduler
	dbClient  *client.Client

	plugin.UnimplementedDestination
}

func (c *PluginClient) Logger() *zerolog.Logger {
	return &c.logger
}

func (c *PluginClient) Sync(ctx context.Context, options plugin.SyncOptions, res chan<- message.SyncMessage) error {
	tt, err := c.tables.FilterDfs(options.Tables, options.SkipTables, options.SkipDependentTables)
	if err != nil {
		return err
	}

	// Check if CDC mode is enabled
	if c.dbClient.IsCDCEnabled() {
		return c.syncCDC(ctx, tt, res)
	}

	// Regular batch sync mode
	schedulerOptions := []scheduler.SyncOption{scheduler.WithSyncDeterministicCQID(options.DeterministicCQID)}
	if options.Shard != nil {
		schedulerOptions = append(schedulerOptions, scheduler.WithShard(options.Shard.Num, options.Shard.Total))
	}

	err = c.scheduler.Sync(ctx, c.dbClient, tt, res, schedulerOptions...)
	if err != nil {
		return fmt.Errorf("failed to run sync: %w", err)
	}

	return nil
}

// syncCDC performs Change Data Capture streaming
func (c *PluginClient) syncCDC(ctx context.Context, tables schema.Tables, res chan<- message.SyncMessage) error {
	cdcConfig := c.dbClient.GetCDCConfig()

	c.logger.Info().
		Bool("initial_snapshot", cdcConfig.InitialSnapshot).
		Str("plugin", cdcConfig.Plugin).
		Msg("Starting CDC mode")

	// Step 1: Perform initial snapshot if enabled
	if cdcConfig.InitialSnapshot {
		c.logger.Info().Msg("Performing initial snapshot")

		// Use regular sync for initial snapshot
		schedulerOptions := []scheduler.SyncOption{scheduler.WithSyncDeterministicCQID(true)}
		err := c.scheduler.Sync(ctx, c.dbClient, tables, res, schedulerOptions...)
		if err != nil {
			return fmt.Errorf("failed to perform initial snapshot: %w", err)
		}

		c.logger.Info().Msg("Initial snapshot completed")
	}

	// Step 2: Initialize CDC client
	cdcClient, err := client.NewCDCClient(ctx, c.logger, c.config.ConnectionString, cdcConfig)
	if err != nil {
		return fmt.Errorf("failed to create CDC client: %w", err)
	}
	defer cdcClient.Close(ctx)

	// Initialize replication slot and publication
	if err := cdcClient.Initialize(ctx); err != nil {
		return fmt.Errorf("failed to initialize CDC: %w", err)
	}

	// Start replication
	if err := cdcClient.StartReplication(ctx); err != nil {
		return fmt.Errorf("failed to start replication: %w", err)
	}

	c.logger.Info().Msg("Streaming CDC changes...")

	// Step 3: Stream changes
	handler := client.NewCDCHandler(c.logger, tables)

	for {
		select {
		case <-ctx.Done():
			c.logger.Info().Msg("CDC streaming stopped by context")
			return ctx.Err()

		default:
			// Receive WAL message
			cdcMsg, err := cdcClient.ReceiveMessage(ctx, cdcConfig.PollInterval.Duration())
			if err != nil {
				c.logger.Warn().Err(err).Msg("Failed to receive CDC message")
				continue
			}

			if cdcMsg == nil {
				continue
			}

			// Handle the message
			messages, err := handler.HandleCDCMessage(ctx, cdcMsg)
			if err != nil {
				c.logger.Warn().Err(err).Msg("Failed to handle CDC message")
				continue
			}

			// Send messages to output channel
			for _, msg := range messages {
				res <- msg
			}

			// Send status update periodically
			if cdcMsg.Type == client.CDCMessageTypeData {
				if err := cdcClient.SendStandbyStatusUpdate(ctx, cdcMsg.WALEnd); err != nil {
					c.logger.Warn().Err(err).Msg("Failed to send status update")
				}
			}
		}
	}
}

func (c *PluginClient) Tables(_ context.Context, options plugin.TableOptions) (schema.Tables, error) {
	tt, err := c.tables.FilterDfs(options.Tables, options.SkipTables, options.SkipDependentTables)
	if err != nil {
		return nil, err
	}

	return tt, nil
}

func (c *PluginClient) Close(ctx context.Context) error {
	if c.dbClient != nil {
		return c.dbClient.Close()
	}
	return nil
}

func Configure(ctx context.Context, logger zerolog.Logger, spec []byte, opts plugin.NewClientOptions) (plugin.Client, error) {
	if opts.NoConnection {
		config := &client.Spec{}
		config.SetDefaults()

		return &PluginClient{
			logger:  logger,
			options: opts,
			tables:  schema.Tables{},
		}, nil
	}

	config := &client.Spec{}
	if err := json.Unmarshal(spec, config); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec: %w", err)
	}
	config.SetDefaults()
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("failed to validate spec: %w", err)
	}

	// Create database client
	dbClient, err := client.New(ctx, logger, *config)
	if err != nil {
		return nil, fmt.Errorf("failed to create database client: %w", err)
	}

	// Discover tables from the database
	tables, err := getTables(ctx, dbClient)
	if err != nil {
		dbClient.Close()
		return nil, fmt.Errorf("failed to discover tables: %w", err)
	}

	return &PluginClient{
		logger:  logger,
		options: opts,
		config:  *config,
		scheduler: scheduler.NewScheduler(
			scheduler.WithLogger(logger),
			scheduler.WithInvocationID(opts.InvocationID),
		),
		tables:   tables,
		dbClient: dbClient,
	}, nil
}

func getTables(ctx context.Context, dbClient *client.Client) (schema.Tables, error) {
	// Discover tables from database
	tableInfos, err := dbClient.DiscoverTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to discover tables: %w", err)
	}

	// Convert discovered tables to schema.Tables
	tables := make(schema.Tables, 0, len(tableInfos))
	for _, tableInfo := range tableInfos {
		table := services.CreateTableFromInfo(tableInfo, dbClient)
		tables = append(tables, table)
	}

	// Transform tables to add necessary metadata
	if err := transformers.TransformTables(tables); err != nil {
		return nil, fmt.Errorf("failed to transform tables: %w", err)
	}

	// Add CloudQuery IDs
	for _, t := range tables {
		schema.AddCqIDs(t)
	}

	return tables, nil
}

func TestConnection(ctx context.Context, logger zerolog.Logger, specBytes []byte) error {
	var s client.Spec
	if err := json.Unmarshal(specBytes, &s); err != nil {
		return &plugin.TestConnError{
			Code:    "INVALID_SPEC",
			Message: fmt.Errorf("failed to unmarshal spec: %w", err),
		}
	}
	s.SetDefaults()

	if err := s.Validate(); err != nil {
		return &plugin.TestConnError{
			Code:    "INVALID_SPEC",
			Message: fmt.Errorf("spec validation failed: %w", err),
		}
	}

	// Try to create a client and connect
	dbClient, err := client.New(ctx, logger, s)
	if err != nil {
		return &plugin.TestConnError{
			Code:    "CONNECTION_FAILED",
			Message: fmt.Errorf("failed to connect to database: %w", err),
		}
	}
	defer dbClient.Close()

	return nil
}
