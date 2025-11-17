# CloudQuery PostgreSQL Source Plugin

This plugin extracts data from PostgreSQL databases and loads it into any supported CloudQuery destination.

## Features

- **Dynamic Schema Discovery**: Automatically discovers tables and columns from PostgreSQL databases
- **Flexible Table Selection**: Filter tables by schema, include/exclude specific tables with wildcard support
- **Type Mapping**: Comprehensive mapping from PostgreSQL data types to Apache Arrow types
- **Batch Processing**: Configurable batch sizes for optimal performance
- **Connection Pooling**: Uses pgx connection pooling for efficient database access

## Configuration

### Example Configuration

```yaml
kind: source
spec:
  name: postgresql
  path: cloudquery/postgresql
  version: v1.0.0
  destinations:
    - name: "destination-name"

  spec:
    # Required: Connection string to your PostgreSQL database
    connection_string: "${POSTGRESQL_CONNECTION_STRING}"
    # Example: "postgres://user:pass@localhost:5432/mydb?sslmode=prefer"

    # Optional: List of schemas to sync (default: all schemas)
    schemas:
      - public
      - custom_schema

    # Optional: List of specific tables to sync (supports wildcards)
    tables:
      - "public.users"
      - "public.orders"
      - "custom_schema.*"

    # Optional: List of tables to exclude (supports wildcards)
    skip_tables:
      - "public.temp_*"
      - "public.audit_log"

    # Optional: Number of rows to fetch per batch (default: 10000)
    batch_size: 10000

    # Optional: Timeout for batch fetching (default: 60s)
    batch_timeout: "60s"
```

## Authentication

The plugin uses standard PostgreSQL authentication methods via the connection string:

- **Username/Password**: `postgres://username:password@host:port/database`
- **SSL/TLS**: Add `?sslmode=require` or `?sslmode=prefer` to the connection string
- **Unix Socket**: `postgres:///dbname?host=/var/run/postgresql`

## Supported PostgreSQL Data Types

The plugin maps PostgreSQL data types to Apache Arrow types:

| PostgreSQL Type | Arrow Type |
|----------------|------------|
| smallint, int2 | Int16 |
| integer, int, int4 | Int32 |
| bigint, int8 | Int64 |
| real, float4 | Float32 |
| double precision, float8 | Float64 |
| numeric, decimal | Float64 |
| varchar, char, text | String |
| boolean, bool | Boolean |
| timestamp, timestamptz | Timestamp (microseconds) |
| date | Date32 |
| time, timetz | Time64 (microseconds) |
| bytea | Binary |
| uuid | String |
| json, jsonb | String |
| Arrays | String |
| And more... | |

## Implementation Details

### Architecture

The plugin follows CloudQuery's plugin-sdk/v4 architecture:

1. **Plugin Definition** (`resources/plugin/plugin.go`): Defines plugin metadata (name, version, kind)
2. **Client** (`client/client.go`): Manages database connections and data fetching
3. **Spec** (`client/spec.go`): Configuration specification and validation
4. **Services** (`resources/services/tables.go`): Table schema discovery and conversion
5. **Plugin Client** (`resources/plugin/client.go`): Implements sync logic and lifecycle methods

### Schema Discovery

The plugin queries PostgreSQL's `information_schema.columns` to discover:
- All tables in specified schemas
- Column names, data types, and constraints
- Table relationships

### Data Fetching

- Uses pgx/v5 for efficient PostgreSQL connectivity
- Implements concurrent fetching via CloudQuery's scheduler
- Batched row retrieval for memory efficiency

## Development

### Building

```bash
cd plugins/source/postgresql
go mod tidy
go build
```

### Project Structure

```
plugins/source/postgresql/
├── main.go                          # Entry point
├── go.mod                           # Go module definition
├── client/
│   ├── client.go                    # Database client implementation
│   └── spec.go                      # Configuration spec
├── resources/
│   ├── plugin/
│   │   ├── plugin.go                # Plugin definition
│   │   └── client.go                # Plugin client implementation
│   └── services/
│       └── tables.go                # Table schema conversion
└── README.md                        # This file
```

## License

This plugin is released under the same license as CloudQuery.
