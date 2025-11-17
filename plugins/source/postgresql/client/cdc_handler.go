package client

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/cloudquery/plugin-sdk/v4/message"
	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/rs/zerolog"
)

// CDCHandler handles CDC events and converts them to CloudQuery messages
type CDCHandler struct {
	logger  zerolog.Logger
	decoder *PgOutputDecoder
	tables  map[string]*schema.Table // Map of table name to schema

	// Track current transaction
	inTransaction bool
	txBeginTime   time.Time
	txMessages    []message.SyncMessage
}

// NewCDCHandler creates a new CDC event handler
func NewCDCHandler(logger zerolog.Logger, tables schema.Tables) *CDCHandler {
	// Build table name to schema map
	tableMap := make(map[string]*schema.Table)
	for _, table := range tables {
		tableMap[table.Name] = table
	}

	return &CDCHandler{
		logger:     logger,
		decoder:    NewPgOutputDecoder(),
		tables:     tableMap,
		txMessages: make([]message.SyncMessage, 0),
	}
}

// HandleCDCMessage processes a CDC message and returns CloudQuery sync messages
func (h *CDCHandler) HandleCDCMessage(ctx context.Context, cdcMsg *CDCMessage) ([]message.SyncMessage, error) {
	if cdcMsg.Type != CDCMessageTypeData {
		// Not a data message, skip
		return nil, nil
	}

	// Decode logical replication message
	lrMsg, err := h.decoder.Decode(cdcMsg.Data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode logical replication message: %w", err)
	}

	// Process the message
	return h.processMessage(ctx, lrMsg, cdcMsg.Timestamp)
}

// processMessage processes a logical replication message
func (h *CDCHandler) processMessage(ctx context.Context, msg LogicalReplicationMessage, timestamp time.Time) ([]message.SyncMessage, error) {
	switch msg := msg.(type) {
	case *BeginMessage:
		return h.handleBegin(msg)
	case *CommitMessage:
		return h.handleCommit(msg)
	case *InsertMessage:
		return h.handleInsert(msg, timestamp)
	case *UpdateMessage:
		return h.handleUpdate(msg, timestamp)
	case *DeleteMessage:
		return h.handleDelete(msg, timestamp)
	case *RelationMessage:
		// Relation messages are used by decoder internally
		h.logger.Debug().
			Str("relation", msg.RelationName).
			Str("namespace", msg.Namespace).
			Msg("Received relation definition")
		return nil, nil
	case *TruncateMessage:
		return h.handleTruncate(msg)
	default:
		h.logger.Debug().Str("type", fmt.Sprintf("%T", msg)).Msg("Ignoring message")
		return nil, nil
	}
}

// handleBegin handles a transaction begin message
func (h *CDCHandler) handleBegin(msg *BeginMessage) ([]message.SyncMessage, error) {
	h.inTransaction = true
	h.txBeginTime = time.Now()
	h.txMessages = h.txMessages[:0] // Clear previous messages

	h.logger.Debug().
		Uint32("xid", msg.XID).
		Msg("Transaction begin")

	return nil, nil
}

// handleCommit handles a transaction commit message
func (h *CDCHandler) handleCommit(msg *CommitMessage) ([]message.SyncMessage, error) {
	if !h.inTransaction {
		h.logger.Warn().Msg("Received commit without begin")
		return nil, nil
	}

	h.inTransaction = false

	h.logger.Debug().
		Int("message_count", len(h.txMessages)).
		Dur("duration", time.Since(h.txBeginTime)).
		Msg("Transaction commit")

	// Return all messages from this transaction
	messages := make([]message.SyncMessage, len(h.txMessages))
	copy(messages, h.txMessages)
	h.txMessages = h.txMessages[:0]

	return messages, nil
}

// handleInsert handles an insert message
func (h *CDCHandler) handleInsert(msg *InsertMessage, timestamp time.Time) ([]message.SyncMessage, error) {
	tableName := fmt.Sprintf("%s.%s", msg.Relation.Namespace, msg.Relation.RelationName)

	// Get table schema
	table, ok := h.tables[tableName]
	if !ok {
		h.logger.Debug().Str("table", tableName).Msg("Table not in sync list, ignoring insert")
		return nil, nil
	}

	// Convert row data to Arrow record
	record, err := h.tupleToArrowRecord(msg.NewRow, msg.Relation, table)
	if err != nil {
		return nil, fmt.Errorf("failed to convert insert to Arrow record: %w", err)
	}

	syncMsg := &message.SyncInsert{
		Record: record,
	}

	// If in transaction, buffer the message
	if h.inTransaction {
		h.txMessages = append(h.txMessages, syncMsg)
		return nil, nil
	}

	// Otherwise return immediately
	return []message.SyncMessage{syncMsg}, nil
}

// handleUpdate handles an update message
func (h *CDCHandler) handleUpdate(msg *UpdateMessage, timestamp time.Time) ([]message.SyncMessage, error) {
	tableName := fmt.Sprintf("%s.%s", msg.Relation.Namespace, msg.Relation.RelationName)

	// Get table schema
	table, ok := h.tables[tableName]
	if !ok {
		h.logger.Debug().Str("table", tableName).Msg("Table not in sync list, ignoring update")
		return nil, nil
	}

	// Convert new row data to Arrow record
	record, err := h.tupleToArrowRecord(msg.NewRow, msg.Relation, table)
	if err != nil {
		return nil, fmt.Errorf("failed to convert update to Arrow record: %w", err)
	}

	// For updates, we treat them as upserts (insert or update)
	syncMsg := &message.SyncInsert{
		Record: record,
	}

	// If in transaction, buffer the message
	if h.inTransaction {
		h.txMessages = append(h.txMessages, syncMsg)
		return nil, nil
	}

	// Otherwise return immediately
	return []message.SyncMessage{syncMsg}, nil
}

// handleDelete handles a delete message
func (h *CDCHandler) handleDelete(msg *DeleteMessage, timestamp time.Time) ([]message.SyncMessage, error) {
	tableName := fmt.Sprintf("%s.%s", msg.Relation.Namespace, msg.Relation.RelationName)

	// Get table schema
	table, ok := h.tables[tableName]
	if !ok {
		h.logger.Debug().Str("table", tableName).Msg("Table not in sync list, ignoring delete")
		return nil, nil
	}

	// Build delete predicates from primary key columns
	predicates := make([]message.Predicate, 0)

	for i, col := range msg.Relation.Columns {
		// Check if this is a primary key column
		isPK := (col.Flags & 1) != 0 // Bit 0 indicates key column
		if !isPK {
			continue
		}

		if msg.OldRow[i].Kind == TupleDataNull {
			continue
		}

		// Create predicate for this column
		pred, err := h.createDeletePredicate(col.Name, msg.OldRow[i], table)
		if err != nil {
			h.logger.Warn().Err(err).Str("column", col.Name).Msg("Failed to create delete predicate")
			continue
		}

		predicates = append(predicates, pred)
	}

	if len(predicates) == 0 {
		h.logger.Warn().Str("table", tableName).Msg("No predicates for delete, skipping")
		return nil, nil
	}

	syncMsg := &message.SyncDeleteRecord{
		DeleteRecord: message.DeleteRecord{
			TableName: tableName,
			WhereClause: message.PredicateGroups{
				{
					GroupingType: "AND",
					Predicates:   predicates,
				},
			},
		},
	}

	// If in transaction, buffer the message
	if h.inTransaction {
		h.txMessages = append(h.txMessages, syncMsg)
		return nil, nil
	}

	// Otherwise return immediately
	return []message.SyncMessage{syncMsg}, nil
}

// handleTruncate handles a truncate message
func (h *CDCHandler) handleTruncate(msg *TruncateMessage) ([]message.SyncMessage, error) {
	h.logger.Info().
		Int("table_count", len(msg.RelationIDs)).
		Msg("Received truncate message (not implemented)")

	// Truncate is not commonly needed in CDC scenarios
	// Could be implemented by sending delete-all messages for affected tables
	return nil, nil
}

// tupleToArrowRecord converts a tuple to an Arrow record
func (h *CDCHandler) tupleToArrowRecord(tupleData []TupleData, relation *RelationMessage, table *schema.Table) (arrow.Record, error) {
	// Create record builder
	builder := array.NewRecordBuilder(memory.DefaultAllocator, table.ToArrowSchema())
	defer builder.Release()

	// Build row data
	rowData := make(map[string]any)

	for i, td := range tupleData {
		if i >= len(relation.Columns) {
			break
		}

		colName := relation.Columns[i].Name

		switch td.Kind {
		case TupleDataNull:
			rowData[colName] = nil
		case TupleDataText:
			// Convert byte array to string (PostgreSQL sends text format)
			rowData[colName] = string(td.Value)
		case TupleDataUnchangedToast:
			// TOAST value unchanged, skip
			continue
		}
	}

	// Append the row
	for i, field := range builder.Fields() {
		colName := table.Columns[i].Name
		value, ok := rowData[colName]

		if !ok || value == nil {
			field.AppendNull()
			continue
		}

		// Append based on field type
		if err := appendValue(field, value); err != nil {
			return nil, fmt.Errorf("failed to append value for column %s: %w", colName, err)
		}
	}

	return builder.NewRecord(), nil
}

// createDeletePredicate creates a delete predicate for a column
func (h *CDCHandler) createDeletePredicate(columnName string, tupleData TupleData, table *schema.Table) (message.Predicate, error) {
	// Find the column in the table schema
	var col schema.Column
	found := false
	for _, c := range table.Columns {
		if c.Name == columnName {
			col = c
			found = true
			break
		}
	}
	if !found {
		return message.Predicate{}, fmt.Errorf("column %s not found in table schema", columnName)
	}

	// Create a single-value record for the predicate
	recordBuilder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(
		[]arrow.Field{{Name: columnName, Type: col.Type}},
		nil,
	))
	defer recordBuilder.Release()

	value := string(tupleData.Value)
	if err := appendValue(recordBuilder.Field(0), value); err != nil {
		return message.Predicate{}, fmt.Errorf("failed to create predicate value: %w", err)
	}

	record := recordBuilder.NewRecord()

	return message.Predicate{
		Operator: "eq",
		Column:   columnName,
		Record:   record,
	}, nil
}

// appendValue appends a value to an array builder based on its type
func appendValue(builder array.Builder, value any) error {
	// For simplicity, handle string values and convert as needed
	strValue, ok := value.(string)
	if !ok {
		return fmt.Errorf("expected string value, got %T", value)
	}

	// Append based on builder type
	switch b := builder.(type) {
	case *array.StringBuilder:
		b.Append(strValue)
	case *array.Int64Builder:
		// Parse as int64
		var val int64
		fmt.Sscanf(strValue, "%d", &val)
		b.Append(val)
	case *array.Int32Builder:
		var val int32
		fmt.Sscanf(strValue, "%d", &val)
		b.Append(val)
	case *array.Float64Builder:
		var val float64
		fmt.Sscanf(strValue, "%f", &val)
		b.Append(val)
	case *array.BooleanBuilder:
		b.Append(strValue == "t" || strValue == "true")
	default:
		// Default to null for unsupported types
		b.AppendNull()
	}

	return nil
}
