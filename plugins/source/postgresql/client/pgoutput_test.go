package client

import (
	"encoding/binary"
	"testing"
)

func TestPgOutputDecoder_DecodeBegin(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// Create a Begin message
	// Format: 'B' + FinalLSN (8 bytes) + CommitTime (8 bytes) + XID (4 bytes)
	data := make([]byte, 21)
	data[0] = 'B'
	binary.BigEndian.PutUint64(data[1:9], 0x123456789ABC)       // FinalLSN
	binary.BigEndian.PutUint64(data[9:17], 0x7FFFFFFFFFFFFFFF)  // CommitTime
	binary.BigEndian.PutUint32(data[17:21], 12345)              // XID

	msg, err := decoder.Decode(data)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	beginMsg, ok := msg.(*BeginMessage)
	if !ok {
		t.Fatalf("Expected *BeginMessage, got %T", msg)
	}

	if beginMsg.FinalLSN != 0x123456789ABC {
		t.Errorf("FinalLSN = %x, want %x", beginMsg.FinalLSN, 0x123456789ABC)
	}
	if beginMsg.XID != 12345 {
		t.Errorf("XID = %d, want 12345", beginMsg.XID)
	}
}

func TestPgOutputDecoder_DecodeCommit(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// Create a Commit message
	// Format: 'C' + Flags (1) + CommitLSN (8) + EndLSN (8) + CommitTime (8)
	data := make([]byte, 26)
	data[0] = 'C'
	data[1] = 0x01                                           // Flags
	binary.BigEndian.PutUint64(data[2:10], 0x100)           // CommitLSN
	binary.BigEndian.PutUint64(data[10:18], 0x200)          // EndLSN
	binary.BigEndian.PutUint64(data[18:26], 0x123456789ABC) // CommitTime

	msg, err := decoder.Decode(data)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	commitMsg, ok := msg.(*CommitMessage)
	if !ok {
		t.Fatalf("Expected *CommitMessage, got %T", msg)
	}

	if commitMsg.Flags != 0x01 {
		t.Errorf("Flags = %x, want 0x01", commitMsg.Flags)
	}
	if commitMsg.CommitLSN != 0x100 {
		t.Errorf("CommitLSN = %x, want 0x100", commitMsg.CommitLSN)
	}
	if commitMsg.EndLSN != 0x200 {
		t.Errorf("EndLSN = %x, want 0x200", commitMsg.EndLSN)
	}
}

func TestPgOutputDecoder_DecodeRelation(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// Create a Relation message
	// Format: 'R' + RelationID (4) + Namespace + RelationName + ReplicaIdentity (1) + Columns
	data := []byte{'R'}

	// Relation ID
	relationID := make([]byte, 4)
	binary.BigEndian.PutUint32(relationID, 16384)
	data = append(data, relationID...)

	// Namespace "public" (length-prefixed string)
	namespace := []byte("public")
	data = append(data, byte(len(namespace)))
	data = append(data, namespace...)

	// Relation name "users" (length-prefixed string)
	tableName := []byte("users")
	data = append(data, byte(len(tableName)))
	data = append(data, tableName...)

	// Replica identity
	data = append(data, 'd') // 'd' for default

	// Number of columns (2 columns)
	columnCount := make([]byte, 2)
	binary.BigEndian.PutUint16(columnCount, 2)
	data = append(data, columnCount...)

	// Column 1: "id" (integer, primary key)
	data = append(data, 0x01) // Flags: key column
	colName := []byte("id")
	data = append(data, byte(len(colName)))
	data = append(data, colName...)
	dataType := make([]byte, 4)
	binary.BigEndian.PutUint32(dataType, 23) // INT4 OID
	data = append(data, dataType...)
	typeMod := make([]byte, 4)
	binary.BigEndian.PutUint32(typeMod, 0xFFFFFFFF) // No modifier
	data = append(data, typeMod...)

	// Column 2: "name" (text)
	data = append(data, 0x00) // Flags: no key
	colName2 := []byte("name")
	data = append(data, byte(len(colName2)))
	data = append(data, colName2...)
	dataType2 := make([]byte, 4)
	binary.BigEndian.PutUint32(dataType2, 25) // TEXT OID
	data = append(data, dataType2...)
	typeMod2 := make([]byte, 4)
	binary.BigEndian.PutUint32(typeMod2, 0xFFFFFFFF)
	data = append(data, typeMod2...)

	msg, err := decoder.Decode(data)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	relMsg, ok := msg.(*RelationMessage)
	if !ok {
		t.Fatalf("Expected *RelationMessage, got %T", msg)
	}

	if relMsg.RelationID != 16384 {
		t.Errorf("RelationID = %d, want 16384", relMsg.RelationID)
	}
	if relMsg.Namespace != "public" {
		t.Errorf("Namespace = %q, want %q", relMsg.Namespace, "public")
	}
	if relMsg.RelationName != "users" {
		t.Errorf("RelationName = %q, want %q", relMsg.RelationName, "users")
	}
	if relMsg.ReplicaIdentity != 'd' {
		t.Errorf("ReplicaIdentity = %c, want 'd'", relMsg.ReplicaIdentity)
	}
	if len(relMsg.Columns) != 2 {
		t.Fatalf("len(Columns) = %d, want 2", len(relMsg.Columns))
	}

	// Check first column
	if relMsg.Columns[0].Name != "id" {
		t.Errorf("Columns[0].Name = %q, want %q", relMsg.Columns[0].Name, "id")
	}
	if relMsg.Columns[0].Flags != 0x01 {
		t.Errorf("Columns[0].Flags = %x, want 0x01", relMsg.Columns[0].Flags)
	}
	if relMsg.Columns[0].DataType != 23 {
		t.Errorf("Columns[0].DataType = %d, want 23", relMsg.Columns[0].DataType)
	}

	// Check second column
	if relMsg.Columns[1].Name != "name" {
		t.Errorf("Columns[1].Name = %q, want %q", relMsg.Columns[1].Name, "name")
	}
	if relMsg.Columns[1].DataType != 25 {
		t.Errorf("Columns[1].DataType = %d, want 25", relMsg.Columns[1].DataType)
	}
}

func TestPgOutputDecoder_DecodeInsert(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// First, register the relation
	relationData := createTestRelation(16384, "public", "users", []string{"id", "name"})
	_, err := decoder.Decode(relationData)
	if err != nil {
		t.Fatalf("Failed to decode relation: %v", err)
	}

	// Create an Insert message
	// Format: 'I' + RelationID (4) + 'N' + ColumnCount (2) + TupleData
	data := []byte{'I'}

	// Relation ID
	relationID := make([]byte, 4)
	binary.BigEndian.PutUint32(relationID, 16384)
	data = append(data, relationID...)

	// Tuple type
	data = append(data, 'N') // New tuple

	// Column count
	columnCount := make([]byte, 2)
	binary.BigEndian.PutUint16(columnCount, 2)
	data = append(data, columnCount...)

	// Column 1: id = 123 (text format)
	data = append(data, 't') // Text data
	value1 := []byte("123")
	length1 := make([]byte, 4)
	binary.BigEndian.PutUint32(length1, uint32(len(value1)))
	data = append(data, length1...)
	data = append(data, value1...)

	// Column 2: name = "Alice" (text format)
	data = append(data, 't') // Text data
	value2 := []byte("Alice")
	length2 := make([]byte, 4)
	binary.BigEndian.PutUint32(length2, uint32(len(value2)))
	data = append(data, length2...)
	data = append(data, value2...)

	msg, err := decoder.Decode(data)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	insertMsg, ok := msg.(*InsertMessage)
	if !ok {
		t.Fatalf("Expected *InsertMessage, got %T", msg)
	}

	if insertMsg.RelationID != 16384 {
		t.Errorf("RelationID = %d, want 16384", insertMsg.RelationID)
	}
	if len(insertMsg.NewRow) != 2 {
		t.Fatalf("len(NewRow) = %d, want 2", len(insertMsg.NewRow))
	}

	// Check first column
	if insertMsg.NewRow[0].Kind != TupleDataText {
		t.Errorf("NewRow[0].Kind = %v, want TupleDataText", insertMsg.NewRow[0].Kind)
	}
	if string(insertMsg.NewRow[0].Value) != "123" {
		t.Errorf("NewRow[0].Value = %q, want %q", string(insertMsg.NewRow[0].Value), "123")
	}

	// Check second column
	if insertMsg.NewRow[1].Kind != TupleDataText {
		t.Errorf("NewRow[1].Kind = %v, want TupleDataText", insertMsg.NewRow[1].Kind)
	}
	if string(insertMsg.NewRow[1].Value) != "Alice" {
		t.Errorf("NewRow[1].Value = %q, want %q", string(insertMsg.NewRow[1].Value), "Alice")
	}
}

func TestPgOutputDecoder_DecodeTupleDataNull(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// Register relation
	relationData := createTestRelation(16384, "public", "users", []string{"id", "name"})
	_, err := decoder.Decode(relationData)
	if err != nil {
		t.Fatalf("Failed to decode relation: %v", err)
	}

	// Create an Insert with NULL value
	data := []byte{'I'}
	relationID := make([]byte, 4)
	binary.BigEndian.PutUint32(relationID, 16384)
	data = append(data, relationID...)
	data = append(data, 'N') // New tuple

	// Column count
	columnCount := make([]byte, 2)
	binary.BigEndian.PutUint16(columnCount, 2)
	data = append(data, columnCount...)

	// Column 1: id = 123
	data = append(data, 't')
	value1 := []byte("123")
	length1 := make([]byte, 4)
	binary.BigEndian.PutUint32(length1, uint32(len(value1)))
	data = append(data, length1...)
	data = append(data, value1...)

	// Column 2: name = NULL
	data = append(data, 'n') // NULL

	msg, err := decoder.Decode(data)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	insertMsg := msg.(*InsertMessage)
	if insertMsg.NewRow[1].Kind != TupleDataNull {
		t.Errorf("NewRow[1].Kind = %v, want TupleDataNull", insertMsg.NewRow[1].Kind)
	}
}

// Helper function to create a test relation message
func createTestRelation(relationID uint32, namespace, tableName string, columns []string) []byte {
	data := []byte{'R'}

	// Relation ID
	relID := make([]byte, 4)
	binary.BigEndian.PutUint32(relID, relationID)
	data = append(data, relID...)

	// Namespace
	data = append(data, byte(len(namespace)))
	data = append(data, []byte(namespace)...)

	// Table name
	data = append(data, byte(len(tableName)))
	data = append(data, []byte(tableName)...)

	// Replica identity
	data = append(data, 'd')

	// Column count
	colCount := make([]byte, 2)
	binary.BigEndian.PutUint16(colCount, uint16(len(columns)))
	data = append(data, colCount...)

	// Add columns
	for i, colName := range columns {
		// Flags (first column is primary key)
		if i == 0 {
			data = append(data, 0x01)
		} else {
			data = append(data, 0x00)
		}

		// Column name
		data = append(data, byte(len(colName)))
		data = append(data, []byte(colName)...)

		// Data type (text = 25)
		dataType := make([]byte, 4)
		binary.BigEndian.PutUint32(dataType, 25)
		data = append(data, dataType...)

		// Type modifier
		typeMod := make([]byte, 4)
		binary.BigEndian.PutUint32(typeMod, 0xFFFFFFFF)
		data = append(data, typeMod...)
	}

	return data
}

func TestPgOutputDecoder_UnknownMessageType(t *testing.T) {
	decoder := NewPgOutputDecoder()

	// Create message with unknown type
	data := []byte{'X', 0x00, 0x01, 0x02}

	_, err := decoder.Decode(data)
	if err == nil {
		t.Error("Decode() expected error for unknown message type, got nil")
	}
}

func TestPgOutputDecoder_EmptyData(t *testing.T) {
	decoder := NewPgOutputDecoder()

	_, err := decoder.Decode([]byte{})
	if err == nil {
		t.Error("Decode() expected error for empty data, got nil")
	}
}
