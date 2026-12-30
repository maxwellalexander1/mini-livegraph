package wal

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// Config holds the settings for the WAL tailer.
type Config struct {
	// ConnString is a normal libpq-style Postgres DSN. The replication
	// parameter is added by Connect; callers do not need to include it.
	ConnString string

	// SlotName is the logical replication slot to create/reuse.
	// Defaults to "livegraph_slot".
	SlotName string

	// Publication is the Postgres publication whose tables are streamed.
	// Defaults to "livegraph_pub".
	Publication string

	// CheckpointFile is where lastFlushedLSN is persisted across restarts.
	// Defaults to "checkpoint.lsn".
	CheckpointFile string
}

const (
	defaultSlotName       = "livegraph_slot"
	defaultPublication    = "livegraph_pub"
	defaultCheckpointFile = "checkpoint.lsn"
	standbyTimeout        = 5 * time.Second
)

func (c Config) slotName() string {
	if c.SlotName != "" {
		return c.SlotName
	}
	return defaultSlotName
}

func (c Config) publication() string {
	if c.Publication != "" {
		return c.Publication
	}
	return defaultPublication
}

func (c Config) checkpointFile() string {
	if c.CheckpointFile != "" {
		return c.CheckpointFile
	}
	return defaultCheckpointFile
}

// TopicEvent is emitted once per committed transaction. Topics lists the
// invalidated topic keys in the order they were seen (deduplicated).
type TopicEvent struct {
	Topics       []string
	CommitLSN    pglogrepl.LSN
	CommitTime   time.Time
	Xid          uint32
	CommitEndLSN pglogrepl.LSN
}

// Tailer consumes logical replication messages from Postgres.
type Tailer struct {
	cfg  Config
	conn *pgconn.PgConn

	// Events receives one TopicEvent per committed transaction.
	Events chan TopicEvent

	lastFlushedLSN pglogrepl.LSN

	// Per-connection relation metadata, keyed by RelationID.
	relations map[uint32]*pglogrepl.RelationMessage

	// State for the transaction currently being decoded.
	pendingTopics []string
	txXid         uint32
}

// New creates a Tailer. It does not open a connection until Connect is called.
func New(cfg Config) *Tailer {
	return &Tailer{
		cfg:       cfg,
		Events:    make(chan TopicEvent, 1024),
		relations: make(map[uint32]*pglogrepl.RelationMessage),
	}
}

// LastFlushedLSN returns the LSN of the most recently committed transaction
// whose topics have been flushed to the Events channel.
func (t *Tailer) LastFlushedLSN() pglogrepl.LSN {
	return t.lastFlushedLSN
}

// Connect opens a logical replication connection, ensures the slot exists, and
// starts streaming the publication.
func (t *Tailer) Connect(ctx context.Context) error {
	cfg, err := pgconn.ParseConfig(t.cfg.ConnString)
	if err != nil {
		return fmt.Errorf("parse conn string: %w", err)
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	// Start-up parameter that switches the connection into walsender mode.
	cfg.RuntimeParams["replication"] = "database"

	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect replication: %w", err)
	}

	ident, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		conn.Close(ctx)
		return fmt.Errorf("identify system: %w", err)
	}

	t.conn = conn
	fmt.Printf("[tailer] connected: system=%s db=%s timeline=%d xlogpos=%s\n",
		ident.SystemID, ident.DBName, ident.Timeline, ident.XLogPos)

	if err := t.EnsureSlot(ctx); err != nil {
		conn.Close(ctx)
		t.conn = nil
		return err
	}

	// Resume from our persisted checkpoint, if any. Without one, start from
	// the slot's own confirmed_flush_lsn (start LSN 0).
	lsn, found, err := loadCheckpoint(t.cfg.checkpointFile())
	if err != nil {
		conn.Close(ctx)
		t.conn = nil
		return fmt.Errorf("load checkpoint: %w", err)
	}
	if found {
		t.lastFlushedLSN = lsn
		fmt.Printf("[tailer] loaded checkpoint %s -> resuming from %s\n", t.cfg.checkpointFile(), lsn)
	} else {
		fmt.Printf("[tailer] no checkpoint at %s; starting from slot position\n", t.cfg.checkpointFile())
	}

	if err := t.startReplication(ctx); err != nil {
		conn.Close(ctx)
		t.conn = nil
		return err
	}
	return nil
}

// EnsureSlot creates the logical replication slot with the pgoutput output
// plugin if it does not already exist. If it exists (e.g. on a server
// restart), this is a no-op and the existing slot is reused so that WAL
// retained for it is not lost.
func (t *Tailer) EnsureSlot(ctx context.Context) error {
	if t.conn == nil {
		return fmt.Errorf("ensure slot: not connected")
	}
	slotName := t.cfg.slotName()

	_, err := pglogrepl.CreateReplicationSlot(ctx, t.conn, slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Mode:           pglogrepl.LogicalReplication,
		SnapshotAction: "NOEXPORT_SNAPSHOT",
	})
	if err == nil {
		fmt.Printf("[tailer] created logical replication slot %q (plugin=pgoutput)\n", slotName)
		return nil
	}

	// 42710 = duplicate_object: the slot already exists.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42710" {
		fmt.Printf("[tailer] reusing existing logical replication slot %q\n", slotName)
		return nil
	}
	return fmt.Errorf("create replication slot %q: %w", slotName, err)
}

// startReplication asks Postgres to start streaming WAL changes for the
// configured slot and publication using the pgoutput plugin, protocol v1.
//
// A start LSN of 0 tells Postgres to begin from the slot's confirmed_flush_lsn
// (the slot's own bookmark), which is what we want on reconnect/restart.
func (t *Tailer) startReplication(ctx context.Context) error {
	opts := pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			"proto_version '1'",
			"publication_names '" + t.cfg.publication() + "'",
		},
	}
	startLSN := t.lastFlushedLSN
	err := pglogrepl.StartReplication(ctx, t.conn, t.cfg.slotName(), startLSN, opts)
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	fmt.Printf("[tailer] replication started: slot=%s publication=%s protocol=1 start_lsn=%s\n",
		t.cfg.slotName(), t.cfg.publication(), startLSN)
	return nil
}

// Run reads replication messages until ctx is canceled or an error occurs.
// Committed topic events are sent to t.Events.
func (t *Tailer) Run(ctx context.Context) error {
	if t.conn == nil {
		return fmt.Errorf("run: not connected")
	}

	nextStandby := time.Now().Add(standbyTimeout)

	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		if time.Now().After(nextStandby) {
			if err := t.sendStandbyStatus(ctx); err != nil {
				return fmt.Errorf("send standby status: %w", err)
			}
			nextStandby = time.Now().Add(standbyTimeout)
		}

		recvCtx, cancel := context.WithDeadline(ctx, nextStandby)
		rawMsg, err := t.conn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("receive message: %w", err)
		}

		if errMsg, ok := rawMsg.(*pgproto3.ErrorResponse); ok {
			return fmt.Errorf("postgres WAL error: %s (code %s)", errMsg.Message, errMsg.Code)
		}

		copyData, ok := rawMsg.(*pgproto3.CopyData)
		if !ok || len(copyData.Data) == 0 {
			continue
		}

		switch copyData.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(copyData.Data[1:])
			if err != nil {
				return fmt.Errorf("parse keepalive: %w", err)
			}
			if pkm.ReplyRequested {
				if err := t.sendStandbyStatus(ctx); err != nil {
					return fmt.Errorf("send standby status: %w", err)
				}
				nextStandby = time.Now().Add(standbyTimeout)
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(copyData.Data[1:])
			if err != nil {
				return fmt.Errorf("parse xlog data: %w", err)
			}
			if err := t.handleWALData(ctx, xld.WALData); err != nil {
				return err
			}
		}
	}
}

// sendStandbyStatus reports the last flushed LSN to Postgres so it can advance
// the slot and recycle WAL. Nothing beyond lastFlushedLSN is ever confirmed.
func (t *Tailer) sendStandbyStatus(ctx context.Context) error {
	lsn := t.lastFlushedLSN
	return pglogrepl.SendStandbyStatusUpdate(ctx, t.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: lsn,
		WALFlushPosition: lsn,
		WALApplyPosition: lsn,
	})
}

// handleWALData decodes one pgoutput message and applies transaction buffering.
func (t *Tailer) handleWALData(ctx context.Context, data []byte) error {
	msg, err := pglogrepl.Parse(data)
	if err != nil {
		return fmt.Errorf("parse pgoutput message: %w", err)
	}

	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		t.relations[m.RelationID] = m

	case *pglogrepl.BeginMessage:
		// Start of a transaction: clear any previous partial state.
		t.pendingTopics = t.pendingTopics[:0]
		t.txXid = m.Xid

	case *pglogrepl.InsertMessage:
		rel, ok := t.relations[m.RelationID]
		if !ok {
			log.Printf("[tailer] insert for unknown relation %d (ignored)", m.RelationID)
			return nil
		}
		if topic, ok := topicForTuple(rel, m.Tuple); ok {
			t.pendingTopics = append(t.pendingTopics, topic)
		}

	case *pglogrepl.UpdateMessage:
		rel, ok := t.relations[m.RelationID]
		if !ok {
			log.Printf("[tailer] update for unknown relation %d (ignored)", m.RelationID)
			return nil
		}
		// Old tuple is present because tables use REPLICA IDENTITY FULL.
		// Emitting both old and new topics invalidates, e.g., both files
		// when a comment is moved from one file to another.
		if m.OldTuple != nil {
			if topic, ok := topicForTuple(rel, m.OldTuple); ok {
				t.pendingTopics = append(t.pendingTopics, topic)
			}
		}
		if m.NewTuple != nil {
			if topic, ok := topicForTuple(rel, m.NewTuple); ok {
				t.pendingTopics = append(t.pendingTopics, topic)
			}
		}

	case *pglogrepl.DeleteMessage:
		rel, ok := t.relations[m.RelationID]
		if !ok {
			log.Printf("[tailer] delete for unknown relation %d (ignored)", m.RelationID)
			return nil
		}
		// Old tuple carries file_id only because of REPLICA IDENTITY FULL.
		if topic, ok := topicForTuple(rel, m.OldTuple); ok {
			t.pendingTopics = append(t.pendingTopics, topic)
		}

	case *pglogrepl.CommitMessage:
		topics := dedupeTopics(t.pendingTopics)
		event := TopicEvent{
			Topics:       topics,
			CommitLSN:    m.CommitLSN,
			CommitTime:   m.CommitTime,
			Xid:          t.txXid,
			CommitEndLSN: m.TransactionEndLSN,
		}
		select {
		case t.Events <- event:
		case <-ctx.Done():
			return nil
		}
		// Only after the event is queued do we consider the transaction
		// flushed. Persist first, then advance the in-memory LSN and tell
		// Postgres. Crash between emit and persist re-emits on restart
		// (at-least-once); persisting before emitting could lose an event.
		t.lastFlushedLSN = m.TransactionEndLSN
		t.pendingTopics = t.pendingTopics[:0]
		if err := saveCheckpoint(t.cfg.checkpointFile(), t.lastFlushedLSN); err != nil {
			return fmt.Errorf("save checkpoint: %w", err)
		}
		// Immediate heartbeat/confirm on commit so Postgres can reclaim WAL.
		if err := t.sendStandbyStatus(ctx); err != nil {
			return fmt.Errorf("send standby status: %w", err)
		}
	}

	return nil
}

// topicForTuple derives a topic key from a tuple using the relation metadata.
// files -> files:id=<id>, comments -> comments:file_id=<file_id>.
func topicForTuple(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (string, bool) {
	if tuple == nil {
		return "", false
	}

	switch rel.RelationName {
	case "files":
		if v, ok := tupleColumn(rel, tuple, "id"); ok {
			return "files:id=" + v, true
		}
	case "comments":
		if v, ok := tupleColumn(rel, tuple, "file_id"); ok {
			return "comments:file_id=" + v, true
		}
	}

	// Fallback for unexpected tables: invalidate at table level.
	return rel.RelationName, rel.RelationName != ""
}

// tupleColumn looks up a named column in a tuple using the relation's column
// order. Returns the text value and true if the column exists and is non-null.
func tupleColumn(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, name string) (string, bool) {
	for i, col := range rel.Columns {
		if col.Name != name {
			continue
		}
		if i >= len(tuple.Columns) {
			return "", false
		}
		tc := tuple.Columns[i]
		if tc.DataType != pglogrepl.TupleDataTypeText {
			return "", false
		}
		return string(tc.Data), true
	}
	return "", false
}

func dedupeTopics(in []string) []string {
	if len(in) <= 1 {
		return append([]string(nil), in...)
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, topic := range in {
		if _, ok := seen[topic]; ok {
			continue
		}
		seen[topic] = struct{}{}
		out = append(out, topic)
	}
	return out
}

// loadCheckpoint reads an LSN from path. A missing file is not an error.
func loadCheckpoint(path string) (pglogrepl.LSN, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	s := strings.TrimSpace(string(data))
	if s == "" {
		return 0, false, nil
	}
	lsn, err := pglogrepl.ParseLSN(s)
	if err != nil {
		return 0, false, fmt.Errorf("parse checkpoint %q: %w", s, err)
	}
	return lsn, true, nil
}

// saveCheckpoint atomically writes lsn to path (temp file + rename) so a
// crash mid-write cannot leave a half-written checkpoint behind.
func saveCheckpoint(path string, lsn pglogrepl.LSN) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(lsn.String()+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Close closes the replication connection, if open.
func (t *Tailer) Close(ctx context.Context) error {
	if t.conn == nil {
		return nil
	}
	err := t.conn.Close(ctx)
	t.conn = nil
	return err
}
