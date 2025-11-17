package client

import (
	"encoding/binary"
	"fmt"
)

// PgOutputDecoder decodes pgoutput logical replication messages
type PgOutputDecoder struct {
	relations map[uint32]*RelationMessage
}

// NewPgOutputDecoder creates a new pgoutput decoder
func NewPgOutputDecoder() *PgOutputDecoder {
	return &PgOutputDecoder{
		relations: make(map[uint32]*RelationMessage),
	}
}

// Decode decodes a logical replication message
func (d *PgOutputDecoder) Decode(data []byte) (LogicalReplicationMessage, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	}

	msgType := data[0]
	data = data[1:]

	switch msgType {
	case 'B': // Begin
		return d.decodeBegin(data)
	case 'C': // Commit
		return d.decodeCommit(data)
	case 'R': // Relation
		return d.decodeRelation(data)
	case 'I': // Insert
		return d.decodeInsert(data)
	case 'U': // Update
		return d.decodeUpdate(data)
	case 'D': // Delete
		return d.decodeDelete(data)
	case 'T': // Truncate
		return d.decodeTruncate(data)
	case 'O': // Origin
		return d.decodeOrigin(data)
	case 'Y': // Type
		return d.decodeType(data)
	default:
		return nil, fmt.Errorf("unknown message type: %c", msgType)
	}
}

// decodeBegin decodes a Begin message
func (d *PgOutputDecoder) decodeBegin(data []byte) (*BeginMessage, error) {
	if len(data) < 20 {
		return nil, fmt.Errorf("begin message too short")
	}

	msg := &BeginMessage{
		FinalLSN:    binary.BigEndian.Uint64(data[0:8]),
		CommitTime:  binary.BigEndian.Uint64(data[8:16]),
		XID:         binary.BigEndian.Uint32(data[16:20]),
	}

	return msg, nil
}

// decodeCommit decodes a Commit message
func (d *PgOutputDecoder) decodeCommit(data []byte) (*CommitMessage, error) {
	if len(data) < 25 {
		return nil, fmt.Errorf("commit message too short")
	}

	msg := &CommitMessage{
		Flags:      data[0],
		CommitLSN:  binary.BigEndian.Uint64(data[1:9]),
		EndLSN:     binary.BigEndian.Uint64(data[9:17]),
		CommitTime: binary.BigEndian.Uint64(data[17:25]),
	}

	return msg, nil
}

// decodeRelation decodes a Relation message
func (d *PgOutputDecoder) decodeRelation(data []byte) (*RelationMessage, error) {
	if len(data) < 7 {
		return nil, fmt.Errorf("relation message too short")
	}

	msg := &RelationMessage{}
	offset := 0

	// Relation ID
	msg.RelationID = binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Namespace
	namespaceLen := int(data[offset])
	offset++
	if offset+namespaceLen > len(data) {
		return nil, fmt.Errorf("invalid namespace length")
	}
	msg.Namespace = string(data[offset : offset+namespaceLen])
	offset += namespaceLen

	// Relation name
	nameLen := int(data[offset])
	offset++
	if offset+nameLen > len(data) {
		return nil, fmt.Errorf("invalid relation name length")
	}
	msg.RelationName = string(data[offset : offset+nameLen])
	offset += nameLen

	// Replica identity
	msg.ReplicaIdentity = data[offset]
	offset++

	// Number of columns
	if offset+2 > len(data) {
		return nil, fmt.Errorf("relation message truncated at column count")
	}
	columnCount := binary.BigEndian.Uint16(data[offset : offset+2])
	offset += 2

	// Columns
	msg.Columns = make([]RelationMessageColumn, columnCount)
	for i := uint16(0); i < columnCount; i++ {
		col := RelationMessageColumn{}

		// Flags
		col.Flags = data[offset]
		offset++

		// Column name
		nameLen := int(data[offset])
		offset++
		if offset+nameLen > len(data) {
			return nil, fmt.Errorf("invalid column name length")
		}
		col.Name = string(data[offset : offset+nameLen])
		offset += nameLen

		// Data type ID
		col.DataType = binary.BigEndian.Uint32(data[offset : offset+4])
		offset += 4

		// Type modifier
		col.TypeModifier = int32(binary.BigEndian.Uint32(data[offset : offset+4]))
		offset += 4

		msg.Columns[i] = col
	}

	// Store relation for later use
	d.relations[msg.RelationID] = msg

	return msg, nil
}

// decodeInsert decodes an Insert message
func (d *PgOutputDecoder) decodeInsert(data []byte) (*InsertMessage, error) {
	if len(data) < 7 {
		return nil, fmt.Errorf("insert message too short")
	}

	msg := &InsertMessage{}
	offset := 0

	// Relation ID
	msg.RelationID = binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Get relation info
	relation, ok := d.relations[msg.RelationID]
	if !ok {
		return nil, fmt.Errorf("unknown relation ID: %d", msg.RelationID)
	}
	msg.Relation = relation

	// Tuple type ('N' for new)
	tupleType := data[offset]
	offset++
	if tupleType != 'N' {
		return nil, fmt.Errorf("expected 'N' tuple type, got %c", tupleType)
	}

	// Number of columns
	columnCount := binary.BigEndian.Uint16(data[offset : offset+2])
	offset += 2

	// Decode tuple data
	tupleData, newOffset, err := d.decodeTupleData(data[offset:], int(columnCount))
	if err != nil {
		return nil, fmt.Errorf("failed to decode tuple data: %w", err)
	}
	offset += newOffset

	msg.NewRow = tupleData

	return msg, nil
}

// decodeUpdate decodes an Update message
func (d *PgOutputDecoder) decodeUpdate(data []byte) (*UpdateMessage, error) {
	if len(data) < 7 {
		return nil, fmt.Errorf("update message too short")
	}

	msg := &UpdateMessage{}
	offset := 0

	// Relation ID
	msg.RelationID = binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Get relation info
	relation, ok := d.relations[msg.RelationID]
	if !ok {
		return nil, fmt.Errorf("unknown relation ID: %d", msg.RelationID)
	}
	msg.Relation = relation

	// Check for old tuple
	tupleType := data[offset]
	offset++

	if tupleType == 'K' || tupleType == 'O' {
		// Old key or old tuple present
		columnCount := binary.BigEndian.Uint16(data[offset : offset+2])
		offset += 2

		tupleData, newOffset, err := d.decodeTupleData(data[offset:], int(columnCount))
		if err != nil {
			return nil, fmt.Errorf("failed to decode old tuple: %w", err)
		}
		offset += newOffset
		msg.OldRow = tupleData

		// Read next tuple type for new tuple
		tupleType = data[offset]
		offset++
	}

	if tupleType != 'N' {
		return nil, fmt.Errorf("expected 'N' tuple type for new tuple, got %c", tupleType)
	}

	// Number of columns for new tuple
	columnCount := binary.BigEndian.Uint16(data[offset : offset+2])
	offset += 2

	// Decode new tuple data
	tupleData, _, err := d.decodeTupleData(data[offset:], int(columnCount))
	if err != nil {
		return nil, fmt.Errorf("failed to decode new tuple: %w", err)
	}

	msg.NewRow = tupleData

	return msg, nil
}

// decodeDelete decodes a Delete message
func (d *PgOutputDecoder) decodeDelete(data []byte) (*DeleteMessage, error) {
	if len(data) < 7 {
		return nil, fmt.Errorf("delete message too short")
	}

	msg := &DeleteMessage{}
	offset := 0

	// Relation ID
	msg.RelationID = binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Get relation info
	relation, ok := d.relations[msg.RelationID]
	if !ok {
		return nil, fmt.Errorf("unknown relation ID: %d", msg.RelationID)
	}
	msg.Relation = relation

	// Tuple type ('K' for key, 'O' for old)
	tupleType := data[offset]
	offset++
	if tupleType != 'K' && tupleType != 'O' {
		return nil, fmt.Errorf("expected 'K' or 'O' tuple type, got %c", tupleType)
	}

	// Number of columns
	columnCount := binary.BigEndian.Uint16(data[offset : offset+2])
	offset += 2

	// Decode tuple data
	tupleData, _, err := d.decodeTupleData(data[offset:], int(columnCount))
	if err != nil {
		return nil, fmt.Errorf("failed to decode tuple data: %w", err)
	}

	msg.OldRow = tupleData

	return msg, nil
}

// decodeTupleData decodes column data
func (d *PgOutputDecoder) decodeTupleData(data []byte, columnCount int) ([]TupleData, int, error) {
	tupleData := make([]TupleData, columnCount)
	offset := 0

	for i := 0; i < columnCount; i++ {
		if offset >= len(data) {
			return nil, 0, fmt.Errorf("tuple data truncated")
		}

		colType := data[offset]
		offset++

		switch colType {
		case 'n': // NULL
			tupleData[i] = TupleData{Kind: TupleDataNull}

		case 'u': // Unchanged TOAST
			tupleData[i] = TupleData{Kind: TupleDataUnchangedToast}

		case 't': // Text format data
			if offset+4 > len(data) {
				return nil, 0, fmt.Errorf("tuple data length truncated")
			}
			length := binary.BigEndian.Uint32(data[offset : offset+4])
			offset += 4

			if offset+int(length) > len(data) {
				return nil, 0, fmt.Errorf("tuple data value truncated")
			}
			value := make([]byte, length)
			copy(value, data[offset:offset+int(length)])
			offset += int(length)

			tupleData[i] = TupleData{
				Kind:  TupleDataText,
				Value: value,
			}

		default:
			return nil, 0, fmt.Errorf("unknown column type: %c", colType)
		}
	}

	return tupleData, offset, nil
}

// decodeTruncate decodes a Truncate message
func (d *PgOutputDecoder) decodeTruncate(data []byte) (*TruncateMessage, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("truncate message too short")
	}

	msg := &TruncateMessage{}
	offset := 0

	// Options
	msg.Options = data[offset]
	offset++

	// Number of relations
	relationCount := binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Relation IDs
	msg.RelationIDs = make([]uint32, relationCount)
	for i := uint32(0); i < relationCount; i++ {
		if offset+4 > len(data) {
			return nil, fmt.Errorf("truncate message truncated")
		}
		msg.RelationIDs[i] = binary.BigEndian.Uint32(data[offset : offset+4])
		offset += 4
	}

	return msg, nil
}

// decodeOrigin decodes an Origin message
func (d *PgOutputDecoder) decodeOrigin(data []byte) (*OriginMessage, error) {
	if len(data) < 9 {
		return nil, fmt.Errorf("origin message too short")
	}

	msg := &OriginMessage{}
	offset := 0

	// Commit LSN
	msg.CommitLSN = binary.BigEndian.Uint64(data[offset : offset+8])
	offset += 8

	// Name
	nameLen := int(data[offset])
	offset++
	if offset+nameLen > len(data) {
		return nil, fmt.Errorf("invalid origin name length")
	}
	msg.Name = string(data[offset : offset+nameLen])

	return msg, nil
}

// decodeType decodes a Type message
func (d *PgOutputDecoder) decodeType(data []byte) (*TypeMessage, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("type message too short")
	}

	msg := &TypeMessage{}
	offset := 0

	// Type ID
	msg.TypeID = binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4

	// Namespace
	namespaceLen := int(data[offset])
	offset++
	if offset+namespaceLen > len(data) {
		return nil, fmt.Errorf("invalid namespace length")
	}
	msg.Namespace = string(data[offset : offset+namespaceLen])
	offset += namespaceLen

	// Type name
	nameLen := int(data[offset])
	offset++
	if offset+nameLen > len(data) {
		return nil, fmt.Errorf("invalid type name length")
	}
	msg.Name = string(data[offset : offset+nameLen])

	return msg, nil
}

// Message types

type LogicalReplicationMessage interface {
	IsLogicalReplicationMessage()
}

type BeginMessage struct {
	FinalLSN   uint64
	CommitTime uint64
	XID        uint32
}

func (*BeginMessage) IsLogicalReplicationMessage() {}

type CommitMessage struct {
	Flags      byte
	CommitLSN  uint64
	EndLSN     uint64
	CommitTime uint64
}

func (*CommitMessage) IsLogicalReplicationMessage() {}

type RelationMessage struct {
	RelationID      uint32
	Namespace       string
	RelationName    string
	ReplicaIdentity byte
	Columns         []RelationMessageColumn
}

func (*RelationMessage) IsLogicalReplicationMessage() {}

type RelationMessageColumn struct {
	Flags        byte
	Name         string
	DataType     uint32
	TypeModifier int32
}

type InsertMessage struct {
	RelationID uint32
	Relation   *RelationMessage
	NewRow     []TupleData
}

func (*InsertMessage) IsLogicalReplicationMessage() {}

type UpdateMessage struct {
	RelationID uint32
	Relation   *RelationMessage
	OldRow     []TupleData
	NewRow     []TupleData
}

func (*UpdateMessage) IsLogicalReplicationMessage() {}

type DeleteMessage struct {
	RelationID uint32
	Relation   *RelationMessage
	OldRow     []TupleData
}

func (*DeleteMessage) IsLogicalReplicationMessage() {}

type TruncateMessage struct {
	Options     byte
	RelationIDs []uint32
}

func (*TruncateMessage) IsLogicalReplicationMessage() {}

type OriginMessage struct {
	CommitLSN uint64
	Name      string
}

func (*OriginMessage) IsLogicalReplicationMessage() {}

type TypeMessage struct {
	TypeID    uint32
	Namespace string
	Name      string
}

func (*TypeMessage) IsLogicalReplicationMessage() {}

type TupleData struct {
	Kind  TupleDataKind
	Value []byte
}

type TupleDataKind int

const (
	TupleDataNull TupleDataKind = iota
	TupleDataUnchangedToast
	TupleDataText
)
