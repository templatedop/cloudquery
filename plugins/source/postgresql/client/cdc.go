package client

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rs/zerolog"
)

// CDCClient handles Change Data Capture operations using PostgreSQL logical replication
type CDCClient struct {
	logger     zerolog.Logger
	connString string
	config     *CDCConfig

	// Replication connection
	replConn *pgconn.PgConn

	// Current LSN position
	currentLSN pgtype.LSN

	// State
	slotCreated bool
	pubCreated  bool
}

// NewCDCClient creates a new CDC client
func NewCDCClient(ctx context.Context, logger zerolog.Logger, connString string, config *CDCConfig) (*CDCClient, error) {
	if config == nil || !config.Enabled {
		return nil, fmt.Errorf("CDC is not enabled")
	}

	client := &CDCClient{
		logger:     logger,
		connString: connString,
		config:     config,
	}

	return client, nil
}

// Initialize sets up the replication slot and publication
func (c *CDCClient) Initialize(ctx context.Context) error {
	// Connect to the database
	conn, err := pgx.Connect(ctx, c.connString)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer conn.Close(ctx)

	// Check if logical replication is enabled
	var walLevel string
	err = conn.QueryRow(ctx, "SHOW wal_level").Scan(&walLevel)
	if err != nil {
		return fmt.Errorf("failed to check wal_level: %w", err)
	}
	if walLevel != "logical" {
		return fmt.Errorf("PostgreSQL wal_level must be 'logical' for CDC. Current value: %s. Set 'wal_level = logical' in postgresql.conf", walLevel)
	}

	// Generate slot name if not provided
	if c.config.ReplicationSlot == "" {
		c.config.ReplicationSlot = fmt.Sprintf("cloudquery_slot_%d", time.Now().Unix())
		c.logger.Info().Str("slot", c.config.ReplicationSlot).Msg("Generated replication slot name")
	}

	// Generate publication name if not provided
	if c.config.Publication == "" {
		c.config.Publication = fmt.Sprintf("cloudquery_pub_%d", time.Now().Unix())
		c.logger.Info().Str("publication", c.config.Publication).Msg("Generated publication name")
	}

	// Create replication slot if it doesn't exist
	if err := c.createReplicationSlot(ctx, conn); err != nil {
		return fmt.Errorf("failed to create replication slot: %w", err)
	}

	// Create publication if it doesn't exist
	if err := c.createPublication(ctx, conn); err != nil {
		return fmt.Errorf("failed to create publication: %w", err)
	}

	c.logger.Info().
		Str("slot", c.config.ReplicationSlot).
		Str("publication", c.config.Publication).
		Msg("CDC initialized successfully")

	return nil
}

// createReplicationSlot creates a logical replication slot
func (c *CDCClient) createReplicationSlot(ctx context.Context, conn *pgx.Conn) error {
	// Check if slot already exists
	var exists bool
	err := conn.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
		c.config.ReplicationSlot,
	).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check replication slot existence: %w", err)
	}

	if exists {
		c.logger.Info().Str("slot", c.config.ReplicationSlot).Msg("Replication slot already exists")
		return nil
	}

	// Create the replication slot
	var slotName, consistentPoint, snapshotName, outputPlugin string
	err = conn.QueryRow(ctx,
		"SELECT * FROM pg_create_logical_replication_slot($1, $2)",
		c.config.ReplicationSlot,
		c.config.Plugin,
	).Scan(&slotName, &consistentPoint, &snapshotName, &outputPlugin)
	if err != nil {
		return fmt.Errorf("failed to create replication slot: %w", err)
	}

	c.slotCreated = true
	c.logger.Info().
		Str("slot", slotName).
		Str("consistent_point", consistentPoint).
		Str("plugin", outputPlugin).
		Msg("Created replication slot")

	return nil
}

// createPublication creates a publication for all tables
func (c *CDCClient) createPublication(ctx context.Context, conn *pgx.Conn) error {
	// Check if publication already exists
	var exists bool
	err := conn.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
		c.config.Publication,
	).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check publication existence: %w", err)
	}

	if exists {
		c.logger.Info().Str("publication", c.config.Publication).Msg("Publication already exists")
		return nil
	}

	// Create publication for all tables
	_, err = conn.Exec(ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR ALL TABLES", pgx.Identifier{c.config.Publication}.Sanitize()))
	if err != nil {
		return fmt.Errorf("failed to create publication: %w", err)
	}

	c.pubCreated = true
	c.logger.Info().Str("publication", c.config.Publication).Msg("Created publication")

	return nil
}

// StartReplication starts the logical replication stream
func (c *CDCClient) StartReplication(ctx context.Context) error {
	// Establish replication connection
	replConfig, err := pgconn.ParseConfig(c.connString)
	if err != nil {
		return fmt.Errorf("failed to parse connection string: %w", err)
	}

	// Set replication mode
	replConfig.RuntimeParams["replication"] = "database"

	c.replConn, err = pgconn.ConnectConfig(ctx, replConfig)
	if err != nil {
		return fmt.Errorf("failed to establish replication connection: %w", err)
	}

	// Determine starting LSN
	var startLSN string
	if c.config.StartLSN != "" {
		startLSN = c.config.StartLSN
	} else {
		startLSN = "0/0" // Start from beginning
	}

	// Build replication options
	options := []string{
		"proto_version '1'",
		fmt.Sprintf("publication_names '%s'", c.config.Publication),
	}

	if c.config.IncludeToastedValues {
		options = append(options, "messages 'true'")
	}

	// Start logical replication
	query := fmt.Sprintf(
		"START_REPLICATION SLOT %s LOGICAL %s (%s)",
		pgx.Identifier{c.config.ReplicationSlot}.Sanitize(),
		startLSN,
		joinOptions(options),
	)

	c.logger.Info().
		Str("slot", c.config.ReplicationSlot).
		Str("start_lsn", startLSN).
		Msg("Starting logical replication")

	// Send the START_REPLICATION command
	err = c.replConn.Exec(ctx, query).Close()
	if err != nil {
		return fmt.Errorf("failed to start replication: %w", err)
	}

	return nil
}

// ReceiveMessage receives the next WAL message from the replication stream
func (c *CDCClient) ReceiveMessage(ctx context.Context, timeout time.Duration) (*CDCMessage, error) {
	// Set receive deadline
	deadline := time.Now().Add(timeout)

	for {
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timeout waiting for WAL message")
		}

		msg, err := c.replConn.ReceiveMessage(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to receive message: %w", err)
		}

		switch msg := msg.(type) {
		case *pgproto3.CopyData:
			return c.parseCopyData(msg.Data)

		case *pgproto3.ErrorResponse:
			return nil, fmt.Errorf("replication error: %s", msg.Message)

		default:
			c.logger.Debug().Str("type", fmt.Sprintf("%T", msg)).Msg("Ignoring message")
		}
	}
}

// parseCopyData parses WAL data from CopyData message
func (c *CDCClient) parseCopyData(data []byte) (*CDCMessage, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty copy data")
	}

	// First byte indicates message type
	msgType := data[0]

	switch msgType {
	case 'w': // XLogData
		return c.parseXLogData(data[1:])
	case 'k': // Primary keepalive message
		return c.parseKeepalive(data[1:])
	default:
		c.logger.Debug().Str("type", string(msgType)).Msg("Unknown message type")
		return nil, nil
	}
}

// parseXLogData parses XLogData message containing WAL records
func (c *CDCClient) parseXLogData(data []byte) (*CDCMessage, error) {
	if len(data) < 24 {
		return nil, fmt.Errorf("xlogdata too short")
	}

	// Parse WAL position
	walStart := pgtype.LSN(uint64(data[0])<<56 | uint64(data[1])<<48 | uint64(data[2])<<40 | uint64(data[3])<<32 |
		uint64(data[4])<<24 | uint64(data[5])<<16 | uint64(data[6])<<8 | uint64(data[7]))

	walEnd := pgtype.LSN(uint64(data[8])<<56 | uint64(data[9])<<48 | uint64(data[10])<<40 | uint64(data[11])<<32 |
		uint64(data[12])<<24 | uint64(data[13])<<16 | uint64(data[14])<<8 | uint64(data[15]))

	// Timestamp
	timestamp := int64(uint64(data[16])<<56 | uint64(data[17])<<48 | uint64(data[18])<<40 | uint64(data[19])<<32 |
		uint64(data[20])<<24 | uint64(data[21])<<16 | uint64(data[22])<<8 | uint64(data[23]))

	// Update current LSN
	c.currentLSN = walEnd

	return &CDCMessage{
		Type:      CDCMessageTypeData,
		WALStart:  walStart,
		WALEnd:    walEnd,
		Timestamp: pgTimeToTime(timestamp),
		Data:      data[24:],
	}, nil
}

// parseKeepalive parses keepalive message
func (c *CDCClient) parseKeepalive(data []byte) (*CDCMessage, error) {
	if len(data) < 17 {
		return nil, fmt.Errorf("keepalive message too short")
	}

	walEnd := pgtype.LSN(uint64(data[0])<<56 | uint64(data[1])<<48 | uint64(data[2])<<40 | uint64(data[3])<<32 |
		uint64(data[4])<<24 | uint64(data[5])<<16 | uint64(data[6])<<8 | uint64(data[7]))

	timestamp := int64(uint64(data[8])<<56 | uint64(data[9])<<48 | uint64(data[10])<<40 | uint64(data[11])<<32 |
		uint64(data[12])<<24 | uint64(data[13])<<16 | uint64(data[14])<<8 | uint64(data[15]))

	replyRequested := data[16] != 0

	c.logger.Debug().
		Str("wal_end", walEnd.String()).
		Bool("reply_requested", replyRequested).
		Msg("Received keepalive")

	if replyRequested {
		if err := c.SendStandbyStatusUpdate(context.Background(), walEnd); err != nil {
			c.logger.Warn().Err(err).Msg("Failed to send status update")
		}
	}

	return &CDCMessage{
		Type:      CDCMessageTypeKeepalive,
		WALEnd:    walEnd,
		Timestamp: pgTimeToTime(timestamp),
	}, nil
}

// SendStandbyStatusUpdate sends a status update to the server
func (c *CDCClient) SendStandbyStatusUpdate(ctx context.Context, lsn pgtype.LSN) error {
	// Build standby status update message
	data := make([]byte, 34)
	data[0] = 'r' // Standby status update

	// Write LSN (received, flushed, applied - all same for simplicity)
	for i := 0; i < 3; i++ {
		offset := 1 + i*8
		data[offset] = byte(lsn >> 56)
		data[offset+1] = byte(lsn >> 48)
		data[offset+2] = byte(lsn >> 40)
		data[offset+3] = byte(lsn >> 32)
		data[offset+4] = byte(lsn >> 24)
		data[offset+5] = byte(lsn >> 16)
		data[offset+6] = byte(lsn >> 8)
		data[offset+7] = byte(lsn)
	}

	// Timestamp (current time in PostgreSQL epoch)
	ts := timeToPgTime(time.Now())
	data[25] = byte(ts >> 56)
	data[26] = byte(ts >> 48)
	data[27] = byte(ts >> 40)
	data[28] = byte(ts >> 32)
	data[29] = byte(ts >> 24)
	data[30] = byte(ts >> 16)
	data[31] = byte(ts >> 8)
	data[32] = byte(ts)

	// Reply requested (0 = no)
	data[33] = 0

	// Send the message
	err := c.replConn.Exec(ctx, string(data)).Close()
	if err != nil {
		return fmt.Errorf("failed to send status update: %w", err)
	}

	return nil
}

// Close closes the CDC client and optionally drops the replication slot
func (c *CDCClient) Close(ctx context.Context) error {
	// Close replication connection
	if c.replConn != nil {
		err := c.replConn.Close(ctx)
		if err != nil {
			c.logger.Warn().Err(err).Msg("Failed to close replication connection")
		}
	}

	// Drop replication slot if configured
	if c.config.DropSlotOnClose && c.slotCreated {
		conn, err := pgx.Connect(ctx, c.connString)
		if err != nil {
			return fmt.Errorf("failed to connect for cleanup: %w", err)
		}
		defer conn.Close(ctx)

		_, err = conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", c.config.ReplicationSlot)
		if err != nil {
			c.logger.Warn().Err(err).Str("slot", c.config.ReplicationSlot).Msg("Failed to drop replication slot")
		} else {
			c.logger.Info().Str("slot", c.config.ReplicationSlot).Msg("Dropped replication slot")
		}
	}

	return nil
}

// GetCurrentLSN returns the current LSN position
func (c *CDCClient) GetCurrentLSN() pgtype.LSN {
	return c.currentLSN
}

// CDCMessage represents a message from the replication stream
type CDCMessage struct {
	Type      CDCMessageType
	WALStart  pgtype.LSN
	WALEnd    pgtype.LSN
	Timestamp time.Time
	Data      []byte
}

type CDCMessageType int

const (
	CDCMessageTypeData CDCMessageType = iota
	CDCMessageTypeKeepalive
)

// Helper functions

func joinOptions(options []string) string {
	result := ""
	for i, opt := range options {
		if i > 0 {
			result += ", "
		}
		result += opt
	}
	return result
}

// pgTimeToTime converts PostgreSQL timestamp to Go time
// PostgreSQL epoch is 2000-01-01, Go epoch is 1970-01-01
func pgTimeToTime(pgTime int64) time.Time {
	// PostgreSQL epoch offset in microseconds
	const pgEpochOffset = 946684800000000 // 2000-01-01 00:00:00 UTC in microseconds from Unix epoch
	return time.Unix(0, (pgTime+pgEpochOffset)*1000)
}

// timeToPgTime converts Go time to PostgreSQL timestamp
func timeToPgTime(t time.Time) int64 {
	const pgEpochOffset = 946684800000000
	return t.UnixNano()/1000 - pgEpochOffset
}
