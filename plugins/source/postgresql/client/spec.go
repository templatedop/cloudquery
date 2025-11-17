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
}

// IncrementalConfig holds configuration for incremental syncs
type IncrementalConfig struct {
	// The column to use as cursor for incremental syncs (e.g., "updated_at", "id")
	CursorColumn string `json:"cursor_column,omitempty" jsonschema:"required,minLength=1"`

	// The table to apply incremental sync to (e.g., "public.users")
	// If not specified, incremental sync will be attempted on all tables that have the cursor column
	Tables []string `json:"tables,omitempty"`
}

const (
	defaultBatchSize    = 10000
	defaultBatchTimeout = 60 * time.Second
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
	return nil
}

// JSONSchema placeholder - would be generated from struct
var JSONSchema string
