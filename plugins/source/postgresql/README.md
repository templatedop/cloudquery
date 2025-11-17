# CloudQuery PostgreSQL Source Plugin

This plugin extracts data from PostgreSQL databases and loads it into any supported CloudQuery destination.

## Features

- **Dynamic Schema Discovery**: Automatically discovers tables and columns from PostgreSQL databases
- **Flexible Table Selection**: Filter tables by schema, include/exclude specific tables with wildcard support
- **Type Mapping**: Comprehensive mapping from PostgreSQL data types to Apache Arrow types
- **Batch Processing**: Configurable batch sizes for optimal performance
- **Connection Pooling**: Uses pgx connection pooling for efficient database access
- **Change Data Capture (CDC)**: Real-time streaming of database changes using PostgreSQL logical replication
  - Similar to Debezium functionality
  - Captures INSERT, UPDATE, DELETE operations in real-time
  - Supports initial snapshot + streaming mode
  - LSN-based resume capability
  - Transaction-aware change batching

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

### CDC Configuration (Change Data Capture)

For real-time streaming of database changes:

```yaml
kind: source
spec:
  name: postgresql
  path: cloudquery/postgresql
  version: v1.0.0
  destinations:
    - name: "destination-name"

  spec:
    connection_string: "${POSTGRESQL_CONNECTION_STRING}"

    # Enable CDC mode
    cdc_config:
      enabled: true

      # Perform initial snapshot before streaming changes (default: true)
      initial_snapshot: true

      # Replication slot name (auto-generated if not specified)
      replication_slot: "cloudquery_slot"

      # Publication name (auto-generated if not specified)
      publication: "cloudquery_pub"

      # Logical decoding plugin: "pgoutput" or "wal2json" (default: pgoutput)
      plugin: "pgoutput"

      # Starting LSN to resume from (optional)
      # start_lsn: "0/12345678"

      # Heartbeat interval to keep replication slot alive (default: 10s)
      heartbeat_interval: "10s"

      # Poll interval for checking new changes (default: 30s)
      poll_interval: "30s"

      # Include unchanged TOAST values in updates (default: false)
      include_toasted_values: false

      # Drop replication slot on close - WARNING: for testing only! (default: false)
      drop_slot_on_close: false
```

## Authentication

The plugin uses standard PostgreSQL authentication methods via the connection string:

- **Username/Password**: `postgres://username:password@host:port/database`
- **SSL/TLS**: Add `?sslmode=require` or `?sslmode=prefer` to the connection string
- **Unix Socket**: `postgres:///dbname?host=/var/run/postgresql`

## CDC Setup (PostgreSQL Configuration)

To use CDC mode, PostgreSQL must be configured for logical replication:

### 1. Enable Logical Replication

Edit `postgresql.conf`:

```ini
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
```

### 2. Grant Replication Permissions

```sql
-- Grant replication role to the user
ALTER USER your_user WITH REPLICATION;

-- Grant necessary permissions
GRANT SELECT ON ALL TABLES IN SCHEMA public TO your_user;
GRANT USAGE ON SCHEMA public TO your_user;
```

### 3. Configure pg_hba.conf

Allow replication connections:

```
# TYPE  DATABASE        USER            ADDRESS                 METHOD
host    replication     your_user       0.0.0.0/0               md5
```

### 4. Restart PostgreSQL

```bash
sudo systemctl restart postgresql
```

### 5. Verify Configuration

```sql
-- Check wal_level
SHOW wal_level;  -- Should return 'logical'

-- Check replication slots
SELECT * FROM pg_replication_slots;

-- Check publications
SELECT * FROM pg_publication;
```

### CDC Behavior

**Snapshot Mode** (`initial_snapshot: true`):
1. First, syncs all existing data from tables (full table scan)
2. Then, streams real-time changes (INSERT, UPDATE, DELETE)
3. Guarantees no data loss between snapshot and streaming

**Streaming-Only Mode** (`initial_snapshot: false`):
1. Starts streaming changes from the current WAL position
2. Only captures changes that occur after plugin starts
3. Use when you don't need historical data or already have a snapshot

**Resume Capability**:
- The plugin tracks the LSN (Log Sequence Number) position
- On restart, it can resume from the last processed position using `start_lsn`
- Replication slots persist the WAL position automatically

### Comparison with Debezium

| Feature | PostgreSQL CDC Plugin | Debezium |
|---------|----------------------|----------|
| Logical Replication | ✅ pgoutput/wal2json | ✅ pgoutput/decoderbufs |
| Initial Snapshot | ✅ | ✅ |
| Transaction Ordering | ✅ | ✅ |
| Resume from LSN | ✅ | ✅ |
| Schema Changes | ⚠️ Requires restart | ✅ Automatic |
| Filtering | ✅ Table-level | ✅ Table & column-level |
| Transformations | Via CloudQuery | Via SMTs |
| Deployment | Standalone binary | Kafka Connect |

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
6. **CDC Components**:
   - `client/cdc.go`: Replication slot and WAL streaming management
   - `client/pgoutput.go`: pgoutput protocol decoder
   - `client/cdc_handler.go`: CDC event processing and Arrow conversion

### Schema Discovery

The plugin queries PostgreSQL's `information_schema.columns` to discover:
- All tables in specified schemas
- Column names, data types, and constraints
- Table relationships

### Data Fetching

**Batch Mode** (default):
- Uses pgx/v5 for efficient PostgreSQL connectivity
- Implements concurrent fetching via CloudQuery's scheduler
- Batched row retrieval for memory efficiency

**CDC Mode** (when enabled):
- Establishes replication connection using pgx replication protocol
- Creates and manages logical replication slot
- Creates publication for specified tables
- Decodes WAL messages using pgoutput format
- Groups changes by transaction for consistency
- Converts logical replication events to Arrow records
- Sends INSERT, UPDATE, DELETE messages to destinations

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
│   ├── spec.go                      # Configuration spec
│   ├── cdc.go                       # CDC replication slot & streaming
│   ├── pgoutput.go                  # pgoutput protocol decoder
│   └── cdc_handler.go               # CDC event handler & converter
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
