package client

import (
	"context"
	"fmt"

	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Client represents a PostgreSQL source client
type Client struct {
	Logger zerolog.Logger
	Spec   Spec
	pool   *pgxpool.Pool
}

func (c *Client) ID() string {
	return "postgresql-source-client"
}

// New creates a new PostgreSQL client
func New(ctx context.Context, logger zerolog.Logger, spec Spec) (*Client, error) {
	// Create connection pool
	poolConfig, err := pgxpool.ParseConfig(spec.ConnectionString)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", err)
	}

	// Create the pool
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}

	// Test the connection
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return &Client{
		Logger: logger,
		Spec:   spec,
		pool:   pool,
	}, nil
}

// Close closes the database connection pool
func (c *Client) Close() error {
	if c.pool != nil {
		c.pool.Close()
	}
	return nil
}

// Pool returns the database connection pool
func (c *Client) Pool() *pgxpool.Pool {
	return c.pool
}

// DiscoverTables discovers all tables in the database based on the configuration
func (c *Client) DiscoverTables(ctx context.Context) ([]TableInfo, error) {
	query := `
		SELECT
			table_schema,
			table_name,
			column_name,
			data_type,
			is_nullable,
			column_default,
			ordinal_position
		FROM information_schema.columns
		WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
		ORDER BY table_schema, table_name, ordinal_position
	`

	rows, err := c.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query information_schema: %w", err)
	}
	defer rows.Close()

	// Group columns by table
	tableMap := make(map[string]*TableInfo)

	for rows.Next() {
		var schemaName, tableName, columnName, dataType, isNullable string
		var columnDefault *string
		var ordinalPosition int

		if err := rows.Scan(&schemaName, &tableName, &columnName, &dataType, &isNullable, &columnDefault, &ordinalPosition); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		tableKey := fmt.Sprintf("%s.%s", schemaName, tableName)

		// Check if we should include this table
		if !c.shouldIncludeTable(schemaName, tableKey) {
			continue
		}

		table, exists := tableMap[tableKey]
		if !exists {
			table = &TableInfo{
				Schema:  schemaName,
				Name:    tableName,
				Columns: []ColumnInfo{},
			}
			tableMap[tableKey] = table
		}

		table.Columns = append(table.Columns, ColumnInfo{
			Name:     columnName,
			DataType: dataType,
			Nullable: isNullable == "YES",
			Default:  columnDefault,
			Position: ordinalPosition,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	// Convert map to slice
	tables := make([]TableInfo, 0, len(tableMap))
	for _, table := range tableMap {
		tables = append(tables, *table)
	}

	return tables, nil
}

// shouldIncludeTable checks if a table should be included based on the spec configuration
func (c *Client) shouldIncludeTable(schemaName, fullTableName string) bool {
	// Check schemas filter
	if len(c.Spec.Schemas) > 0 {
		found := false
		for _, s := range c.Spec.Schemas {
			if s == schemaName {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}

	// Check skip tables
	for _, skipTable := range c.Spec.SkipTables {
		if matchesPattern(fullTableName, skipTable) {
			return false
		}
	}

	// Check include tables
	if len(c.Spec.Tables) > 0 {
		for _, includeTable := range c.Spec.Tables {
			if matchesPattern(fullTableName, includeTable) {
				return true
			}
		}
		return false
	}

	return true
}

// matchesPattern checks if a table name matches a pattern (supports simple wildcards)
func matchesPattern(tableName, pattern string) bool {
	// Simple wildcard matching - for production, use a proper glob library
	if pattern == tableName {
		return true
	}
	// Handle "*" wildcard at the end (e.g., "public.*")
	if len(pattern) > 0 && pattern[len(pattern)-1] == '*' {
		prefix := pattern[:len(pattern)-1]
		return len(tableName) >= len(prefix) && tableName[:len(prefix)] == prefix
	}
	return false
}

// TableInfo holds information about a database table
type TableInfo struct {
	Schema  string
	Name    string
	Columns []ColumnInfo
}

// ColumnInfo holds information about a database column
type ColumnInfo struct {
	Name     string
	DataType string
	Nullable bool
	Default  *string
	Position int
}

// FullName returns the fully qualified table name
func (t *TableInfo) FullName() string {
	return fmt.Sprintf("%s.%s", t.Schema, t.Name)
}

// FetchTableData fetches all data from a table
func (c *Client) FetchTableData(ctx context.Context, tableInfo TableInfo, res chan<- any) error {
	query := fmt.Sprintf("SELECT * FROM %s.%s", tableInfo.Schema, tableInfo.Name)

	rows, err := c.pool.Query(ctx, query)
	if err != nil {
		return fmt.Errorf("failed to query table %s: %w", tableInfo.FullName(), err)
	}
	defer rows.Close()

	// Get field descriptions to map column names
	fieldDescriptions := rows.FieldDescriptions()

	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return fmt.Errorf("failed to get row values: %w", err)
		}

		// Create a map of column name to value
		rowData := make(map[string]any)
		for i, val := range values {
			colName := string(fieldDescriptions[i].Name)
			rowData[colName] = val
		}

		res <- rowData
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("error iterating rows: %w", err)
	}

	return nil
}

// IsCDCEnabled returns true if CDC is enabled in the spec
func (c *Client) IsCDCEnabled() bool {
	return c.Spec.CDCConfig != nil && c.Spec.CDCConfig.Enabled
}

// GetCDCConfig returns the CDC configuration
func (c *Client) GetCDCConfig() *CDCConfig {
	return c.Spec.CDCConfig
}
