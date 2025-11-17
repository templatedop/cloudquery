# PostgreSQL Source Plugin - Test Suite

This directory contains comprehensive tests for the PostgreSQL source plugin's CDC functionality.

## Test Files

### `spec_test.go` - Configuration & Validation Tests
Tests for the plugin specification and configuration:
- **TestSpec_SetDefaults**: Validates default value assignment for batch size, timeouts, and CDC config
- **TestSpec_Validate**: Tests validation logic for:
  - Missing connection strings
  - Invalid CDC plugin names
  - LSN format validation
  - Mutual exclusivity of incremental and CDC modes
  - Required cursor columns for incremental sync
- **TestCDCConfig_Defaults**: Verifies CDC-specific default values (plugin, intervals)

**Coverage**: Configuration parsing, validation, and defaults

### `pgoutput_test.go` - Protocol Decoder Tests
Tests for PostgreSQL logical replication protocol decoding:
- **TestPgOutputDecoder_DecodeBegin**: Tests transaction begin message parsing
- **TestPgOutputDecoder_DecodeCommit**: Tests transaction commit message parsing
- **TestPgOutputDecoder_DecodeRelation**: Tests table metadata message parsing
  - Validates relation ID, namespace, table name extraction
  - Tests column metadata parsing (names, types, flags)
  - Verifies primary key column identification
- **TestPgOutputDecoder_DecodeInsert**: Tests INSERT operation decoding
  - Tuple data extraction
  - Text format value parsing
- **TestPgOutputDecoder_DecodeTupleDataNull**: Tests NULL value handling
- **TestPgOutputDecoder_UnknownMessageType**: Tests error handling for unknown messages
- **TestPgOutputDecoder_EmptyData**: Tests error handling for malformed data

**Coverage**: Binary protocol parsing, message type detection, error handling

### `cdc_handler_test.go` - Event Processing Tests
Tests for CDC event handling and conversion to CloudQuery messages:
- **TestCDCHandler_HandleBeginCommit**: Tests transaction lifecycle management
  - Transaction state tracking
  - Message buffering during transactions
- **TestCDCHandler_HandleInsert**: Tests INSERT message processing
  - Conversion to SyncInsert messages
  - Arrow record generation
- **TestCDCHandler_HandleUpdate**: Tests UPDATE message processing
  - Upsert logic (treated as inserts)
- **TestCDCHandler_HandleDelete**: Tests DELETE message processing
  - Predicate generation from primary keys
  - SyncDeleteRecord message creation
- **TestCDCHandler_TransactionBatching**: Tests transaction-aware batching
  - Message buffering during open transactions
  - Batch emission on commit
  - Buffer clearing
- **TestCDCHandler_IgnoreUnknownTable**: Tests filtering of non-synced tables
- **TestCDCHandler_HandleNullValues**: Tests NULL value handling in records

**Coverage**: Event processing, transaction management, Arrow conversion

### `cdc_test.go` - Utility Function Tests
Tests for CDC helper functions:
- **TestPgTimeConversion**: Tests bidirectional time conversion
  - PostgreSQL epoch (2000-01-01) to Unix epoch conversion
  - Microsecond precision handling
- **TestPgTimeToTime**: Tests PostgreSQL timestamp to Go time conversion
- **TestTimeToPgTime**: Tests Go time to PostgreSQL timestamp conversion
- **TestJoinOptions**: Tests SQL option string formatting
- **TestCDCMessageType**: Tests CDC message type constants

**Coverage**: Time utilities, formatting helpers

## Running Tests

### Prerequisites
1. Go 1.24.7 or later
2. Network access for `go mod tidy` (first time only)

### Run All Tests
```bash
cd plugins/source/postgresql
go test -v ./client/...
```

### Run Specific Test File
```bash
go test -v ./client -run TestSpec
go test -v ./client -run TestPgOutput
go test -v ./client -run TestCDCHandler
```

### Run with Coverage
```bash
go test -v -cover ./client/...
```

### Run with Race Detection
```bash
go test -v -race ./client/...
```

## Test Coverage Summary

| Component | Test File | Tests | Coverage |
|-----------|-----------|-------|----------|
| Spec & Config | `spec_test.go` | 11 test cases | Configuration, validation, defaults |
| pgoutput Decoder | `pgoutput_test.go` | 8 test cases | Protocol parsing, all message types |
| CDC Handler | `cdc_handler_test.go` | 8 test cases | Event processing, transactions |
| Utilities | `cdc_test.go` | 5 test cases | Time conversion, helpers |

**Total**: ~32 test cases covering all major CDC components

## What's Tested

✅ **Configuration Management**
- Spec parsing and validation
- Default value assignment
- Error handling for invalid configs

✅ **Protocol Decoding**
- All pgoutput message types (Begin, Commit, Relation, Insert, Update, Delete)
- Binary data parsing
- Tuple data extraction
- NULL value handling
- Error conditions

✅ **Event Processing**
- INSERT/UPDATE/DELETE operations
- Transaction boundaries
- Message batching
- Primary key extraction
- Arrow record generation

✅ **Utilities**
- Time conversions (PostgreSQL ↔ Go)
- Option formatting
- Type constants

## What's Not Tested (Requires Integration)

The following require a real PostgreSQL database and are tested via integration tests:
- Actual replication slot creation
- Live WAL streaming
- Network error handling
- Long-running stream behavior
- Replication slot lifecycle management
- Publication management

## Continuous Integration

These tests should be run in CI/CD pipelines:
```yaml
test:
  script:
    - go test -v -race -cover ./client/...
```

## Adding New Tests

When adding new functionality:
1. Add unit tests for new functions
2. Add integration tests for database interactions
3. Update this README with new test descriptions
4. Maintain >80% code coverage target
