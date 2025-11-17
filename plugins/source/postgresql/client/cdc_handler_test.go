package client

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/cloudquery/plugin-sdk/v4/message"
	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/rs/zerolog"
)

func TestCDCHandler_HandleBeginCommit(t *testing.T) {
	logger := zerolog.Nop()
	handler := NewCDCHandler(logger, schema.Tables{})

	// Test Begin message
	beginMsg := &BeginMessage{
		FinalLSN:   0x123456,
		CommitTime: uint64(time.Now().Unix()),
		XID:        12345,
	}

	messages, err := handler.processMessage(context.Background(), beginMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(BeginMessage) error = %v", err)
	}
	if messages != nil {
		t.Error("Begin message should not produce sync messages")
	}
	if !handler.inTransaction {
		t.Error("inTransaction should be true after Begin")
	}

	// Test Commit message
	commitMsg := &CommitMessage{
		Flags:      0x01,
		CommitLSN:  0x123456,
		EndLSN:     0x123457,
		CommitTime: uint64(time.Now().Unix()),
	}

	messages, err = handler.processMessage(context.Background(), commitMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(CommitMessage) error = %v", err)
	}
	if handler.inTransaction {
		t.Error("inTransaction should be false after Commit")
	}
}

func TestCDCHandler_HandleInsert(t *testing.T) {
	logger := zerolog.Nop()

	// Create test table schema
	testTable := &schema.Table{
		Name: "public.users",
		Columns: []schema.Column{
			{
				Name: "id",
				Type: arrow.PrimitiveTypes.Int64,
			},
			{
				Name: "name",
				Type: arrow.BinaryTypes.String,
			},
		},
	}

	handler := NewCDCHandler(logger, schema.Tables{testTable})

	// Create relation message
	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "users",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23},
			{Name: "name", Flags: 0x00, DataType: 25},
		},
	}

	// Store relation in decoder
	handler.decoder.relations[16384] = relation

	// Create insert message
	insertMsg := &InsertMessage{
		RelationID: 16384,
		Relation:   relation,
		NewRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
			{Kind: TupleDataText, Value: []byte("Alice")},
		},
	}

	// Not in transaction - should return message immediately
	messages, err := handler.processMessage(context.Background(), insertMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(InsertMessage) error = %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(messages))
	}

	syncInsert, ok := messages[0].(*message.SyncInsert)
	if !ok {
		t.Fatalf("Expected *message.SyncInsert, got %T", messages[0])
	}
	if syncInsert.Record == nil {
		t.Fatal("Record should not be nil")
	}
}

func TestCDCHandler_HandleUpdate(t *testing.T) {
	logger := zerolog.Nop()

	testTable := &schema.Table{
		Name: "public.users",
		Columns: []schema.Column{
			{
				Name: "id",
				Type: arrow.PrimitiveTypes.Int64,
			},
			{
				Name: "name",
				Type: arrow.BinaryTypes.String,
			},
		},
	}

	handler := NewCDCHandler(logger, schema.Tables{testTable})

	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "users",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23},
			{Name: "name", Flags: 0x00, DataType: 25},
		},
	}
	handler.decoder.relations[16384] = relation

	// Create update message
	updateMsg := &UpdateMessage{
		RelationID: 16384,
		Relation:   relation,
		OldRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
			{Kind: TupleDataText, Value: []byte("Alice")},
		},
		NewRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
			{Kind: TupleDataText, Value: []byte("Bob")},
		},
	}

	messages, err := handler.processMessage(context.Background(), updateMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(UpdateMessage) error = %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(messages))
	}

	// Updates are treated as inserts (upserts)
	_, ok := messages[0].(*message.SyncInsert)
	if !ok {
		t.Fatalf("Expected *message.SyncInsert, got %T", messages[0])
	}
}

func TestCDCHandler_HandleDelete(t *testing.T) {
	logger := zerolog.Nop()

	testTable := &schema.Table{
		Name: "public.users",
		Columns: []schema.Column{
			{
				Name: "id",
				Type: arrow.PrimitiveTypes.Int64,
			},
			{
				Name: "name",
				Type: arrow.BinaryTypes.String,
			},
		},
	}

	handler := NewCDCHandler(logger, schema.Tables{testTable})

	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "users",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23}, // Primary key
			{Name: "name", Flags: 0x00, DataType: 25},
		},
	}
	handler.decoder.relations[16384] = relation

	// Create delete message
	deleteMsg := &DeleteMessage{
		RelationID: 16384,
		Relation:   relation,
		OldRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
			{Kind: TupleDataText, Value: []byte("Alice")},
		},
	}

	messages, err := handler.processMessage(context.Background(), deleteMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(DeleteMessage) error = %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(messages))
	}

	deleteRecord, ok := messages[0].(*message.SyncDeleteRecord)
	if !ok {
		t.Fatalf("Expected *message.SyncDeleteRecord, got %T", messages[0])
	}
	if deleteRecord.TableName != "public.users" {
		t.Errorf("TableName = %q, want %q", deleteRecord.TableName, "public.users")
	}
	if len(deleteRecord.WhereClause) == 0 {
		t.Error("WhereClause should not be empty")
	}
}

func TestCDCHandler_TransactionBatching(t *testing.T) {
	logger := zerolog.Nop()

	testTable := &schema.Table{
		Name: "public.users",
		Columns: []schema.Column{
			{
				Name: "id",
				Type: arrow.PrimitiveTypes.Int64,
			},
			{
				Name: "name",
				Type: arrow.BinaryTypes.String,
			},
		},
	}

	handler := NewCDCHandler(logger, schema.Tables{testTable})

	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "users",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23},
			{Name: "name", Flags: 0x00, DataType: 25},
		},
	}
	handler.decoder.relations[16384] = relation

	// Start transaction
	beginMsg := &BeginMessage{XID: 12345}
	_, err := handler.processMessage(context.Background(), beginMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(Begin) error = %v", err)
	}

	// Insert 3 records in transaction
	for i := 0; i < 3; i++ {
		insertMsg := &InsertMessage{
			RelationID: 16384,
			Relation:   relation,
			NewRow: []TupleData{
				{Kind: TupleDataText, Value: []byte("123")},
				{Kind: TupleDataText, Value: []byte("Alice")},
			},
		}
		messages, err := handler.processMessage(context.Background(), insertMsg, time.Now())
		if err != nil {
			t.Fatalf("processMessage(Insert) error = %v", err)
		}
		// Messages should be buffered
		if messages != nil {
			t.Error("Messages should be buffered during transaction")
		}
	}

	// Check buffered messages
	if len(handler.txMessages) != 3 {
		t.Errorf("Expected 3 buffered messages, got %d", len(handler.txMessages))
	}

	// Commit transaction
	commitMsg := &CommitMessage{}
	messages, err := handler.processMessage(context.Background(), commitMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage(Commit) error = %v", err)
	}

	// All messages should be returned
	if len(messages) != 3 {
		t.Errorf("Expected 3 messages after commit, got %d", len(messages))
	}

	// Buffer should be cleared
	if len(handler.txMessages) != 0 {
		t.Error("Transaction buffer should be cleared after commit")
	}
}

func TestCDCHandler_IgnoreUnknownTable(t *testing.T) {
	logger := zerolog.Nop()

	// Handler with empty table list
	handler := NewCDCHandler(logger, schema.Tables{})

	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "unknown_table",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23},
		},
	}
	handler.decoder.relations[16384] = relation

	// Insert to unknown table
	insertMsg := &InsertMessage{
		RelationID: 16384,
		Relation:   relation,
		NewRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
		},
	}

	messages, err := handler.processMessage(context.Background(), insertMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage() error = %v", err)
	}

	// Should return no messages for unknown table
	if messages != nil {
		t.Error("Should not produce messages for unknown table")
	}
}

func TestCDCHandler_HandleNullValues(t *testing.T) {
	logger := zerolog.Nop()

	testTable := &schema.Table{
		Name: "public.users",
		Columns: []schema.Column{
			{
				Name: "id",
				Type: arrow.PrimitiveTypes.Int64,
			},
			{
				Name: "name",
				Type: arrow.BinaryTypes.String,
			},
		},
	}

	handler := NewCDCHandler(logger, schema.Tables{testTable})

	relation := &RelationMessage{
		RelationID:   16384,
		Namespace:    "public",
		RelationName: "users",
		Columns: []RelationMessageColumn{
			{Name: "id", Flags: 0x01, DataType: 23},
			{Name: "name", Flags: 0x00, DataType: 25},
		},
	}
	handler.decoder.relations[16384] = relation

	// Insert with NULL value
	insertMsg := &InsertMessage{
		RelationID: 16384,
		Relation:   relation,
		NewRow: []TupleData{
			{Kind: TupleDataText, Value: []byte("123")},
			{Kind: TupleDataNull}, // NULL name
		},
	}

	messages, err := handler.processMessage(context.Background(), insertMsg, time.Now())
	if err != nil {
		t.Fatalf("processMessage() error = %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("Expected 1 message, got %d", len(messages))
	}

	syncInsert, ok := messages[0].(*message.SyncInsert)
	if !ok {
		t.Fatalf("Expected *message.SyncInsert, got %T", messages[0])
	}
	if syncInsert.Record == nil {
		t.Fatal("Record should not be nil")
	}
}
