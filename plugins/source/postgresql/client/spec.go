package client

import (
	"errors"
	"time"

	"github.com/cloudquery/plugin-sdk/v4/configtype"
)

type Spec struct {
	// Connection string to connect to the database. This can be a DSN or a URI, for example:
	//
	// - `"user=user password=pass host=localhost port=5432 dbname=mydb sslmode=disable"` DSN format
	// - `"postgres://user:pass@localhost:5432/mydb?sslmode=prefer"` connect with tcp and prefer TLS
	// - `"postgres://user:pass@localhost:5432/mydb?sslmode=disable"` connect with tcp and disable TLS
	ConnectionString string `json:"connection_string,omitempty" jsonschema:"required,minLength=1,example=${POSTGRESQL_CONNECTION_STRING}"`

	// List of schemas to sync. If empty, all schemas will be synced (excluding internal schemas).
	Schemas []string `json:"schemas,omitempty" jsonschema:"default=[]"`

	// List of tables to sync in the format "schema.table". If empty, all tables from the specified schemas will be synced.
	// Supports wildcards like "public.*" or "schema.prefix_*"
	Tables []string `json:"tables,omitempty" jsonschema:"default=[]"`

	// List of tables to skip in the format "schema.table". Supports wildcards.
	SkipTables []string `json:"skip_tables,omitempty" jsonschema:"default=[]"`

	// Number of rows to fetch per batch
	BatchSize int64 `json:"batch_size,omitempty" jsonschema:"minimum=1,default=10000"`

	// Timeout for fetching a batch of rows
	BatchTimeout configtype.Duration `json:"batch_timeout,omitempty" jsonschema:"default=60s"`

	// Enable incremental sync based on a cursor column (e.g., updated_at timestamp)
	// When enabled, only new/updated rows will be synced
	IncrementalConfig *IncrementalConfig `json:"incremental_config,omitempty"`

	// Enable Change Data Capture (CDC) mode for real-time streaming of database changes
	// Uses PostgreSQL logical replication to capture INSERT, UPDATE, DELETE operations
	CDCConfig *CDCConfig `json:"cdc_config,omitempty"`
}

// IncrementalConfig holds configuration for incremental syncs
type IncrementalConfig struct {
	// The column to use as cursor for incremental syncs (e.g., "updated_at", "id")
	CursorColumn string `json:"cursor_column,omitempty" jsonschema:"required,minLength=1"`

	// The table to apply incremental sync to (e.g., "public.users")
	// If not specified, incremental sync will be attempted on all tables that have the cursor column
	Tables []string `json:"tables,omitempty"`
}

// CDCConfig holds configuration for Change Data Capture mode
type CDCConfig struct {
	// Enable CDC mode (default: false)
	Enabled bool `json:"enabled,omitempty" jsonschema:"default=false"`

	// Name of the replication slot to use. If not specified, one will be created automatically
	// Format: "cloudquery_<plugin_name>_<timestamp>"
	ReplicationSlot string `json:"replication_slot,omitempty" jsonschema:"minLength=1"`

	// Publication name for logical replication. If not specified, one will be created automatically
	// Format: "cloudquery_pub_<timestamp>"
	Publication string `json:"publication,omitempty" jsonschema:"minLength=1"`

	// Plugin to use for logical decoding. Options: "pgoutput" (default), "wal2json"
	// pgoutput is built-in and recommended for PostgreSQL 10+
	Plugin string `json:"plugin,omitempty" jsonschema:"enum=pgoutput,enum=wal2json,default=pgoutput"`

	// Whether to perform an initial snapshot before streaming changes
	// When true: first sync loads all existing data, then streams changes
	// When false: only streams changes from the current point (default: true)
	InitialSnapshot bool `json:"initial_snapshot,omitempty" jsonschema:"default=true"`

	// Starting LSN (Log Sequence Number) to resume from. If not specified, starts from current position
	// Format: "0/12345678"
	StartLSN string `json:"start_lsn,omitempty"`

	// Heartbeat interval for keeping replication slot alive (default: 10s)
	HeartbeatInterval configtype.Duration `json:"heartbeat_interval,omitempty" jsonschema:"default=10s"`

	// Maximum time to wait for changes before returning (default: 30s)
	// This prevents blocking indefinitely when no changes occur
	PollInterval configtype.Duration `json:"poll_interval,omitempty" jsonschema:"default=30s"`

	// Whether to include unchanged TOAST values in UPDATE messages
	// TOAST (The Oversized-Attribute Storage Technique) is used for large field values
	IncludeToastedValues bool `json:"include_toasted_values,omitempty" jsonschema:"default=false"`

	// Whether to drop the replication slot when the sync completes
	// WARNING: This will lose the replication position. Use for testing only. (default: false)
	DropSlotOnClose bool `json:"drop_slot_on_close,omitempty" jsonschema:"default=false"`
}

const (
	defaultBatchSize          = 10000
	defaultBatchTimeout       = 60 * time.Second
	defaultHeartbeatInterval  = 10 * time.Second
	defaultPollInterval       = 30 * time.Second
	defaultCDCPlugin          = "pgoutput"
	defaultInitialSnapshot    = true
	defaultDropSlotOnClose    = false
	defaultIncludeToastValues = false
)

func (s *Spec) SetDefaults() {
	if s.BatchSize <= 0 {
		s.BatchSize = defaultBatchSize
	}
	if s.BatchTimeout.Duration() <= 0 {
		s.BatchTimeout = configtype.NewDuration(defaultBatchTimeout)
	}
	if s.Schemas == nil {
		s.Schemas = []string{}
	}
	if s.Tables == nil {
		s.Tables = []string{}
	}
	if s.SkipTables == nil {
		s.SkipTables = []string{}
	}

	// Set CDC defaults if CDC is enabled
	if s.CDCConfig != nil && s.CDCConfig.Enabled {
		if s.CDCConfig.Plugin == "" {
			s.CDCConfig.Plugin = defaultCDCPlugin
		}
		if s.CDCConfig.HeartbeatInterval.Duration() <= 0 {
			s.CDCConfig.HeartbeatInterval = configtype.NewDuration(defaultHeartbeatInterval)
		}
		if s.CDCConfig.PollInterval.Duration() <= 0 {
			s.CDCConfig.PollInterval = configtype.NewDuration(defaultPollInterval)
		}
		// InitialSnapshot defaults are handled by the boolean default value
	}
}

func (s *Spec) Validate() error {
	if len(s.ConnectionString) == 0 {
		return errors.New("`connection_string` is required")
	}
	if s.IncrementalConfig != nil {
		if len(s.IncrementalConfig.CursorColumn) == 0 {
			return errors.New("`incremental_config.cursor_column` is required when incremental_config is set")
		}
	}
	if s.CDCConfig != nil && s.CDCConfig.Enabled {
		// Validate CDC plugin
		if s.CDCConfig.Plugin != "pgoutput" && s.CDCConfig.Plugin != "wal2json" {
			return errors.New("`cdc_config.plugin` must be either 'pgoutput' or 'wal2json'")
		}
		// Validate LSN format if provided
		if s.CDCConfig.StartLSN != "" {
			// Basic LSN format validation (e.g., "0/12345678")
			if len(s.CDCConfig.StartLSN) < 3 || s.CDCConfig.StartLSN[0] < '0' {
				return errors.New("`cdc_config.start_lsn` must be in format '0/12345678'")
			}
		}
		// Warn if both incremental and CDC are enabled
		if s.IncrementalConfig != nil {
			return errors.New("cannot enable both `incremental_config` and `cdc_config` simultaneously")
		}
	}
	return nil
}

// JSONSchema placeholder - would be generated from struct
var JSONSchema string
