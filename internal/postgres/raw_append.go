package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"io"
	"maps"
	"slices"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
)

// Policy changes invalidate the persisted copy even when the source
// itself has not changed.
func (s *RawProjectionStore) checkpointKey(source string) string {
	o := s.options.Content
	parts := []string{"checkpoint-v1", source, string(o.ArchiveContent), string(o.ToolResultImages)}
	return rawDigest(append(parts, slices.Sorted(maps.Keys(o.BlockedResultCategories))...)...)
}

func (s *RawProjectionStore) keepCheckpoint(p rawderive.ParsedManifest) bool {
	o := s.options.Content
	if o.ArchiveContent.OmitsToolContent() || o.ToolResultImages != config.ToolResultImagesKeep {
		return false
	}
	if len(o.BlockedResultCategories) == 0 {
		return true
	}
	// Tool results without an attributable call cannot be classified safely.
	for _, r := range p.Outcome.Results {
		known := map[string]bool{}
		for _, m := range r.Result.Messages {
			for _, call := range m.ToolCalls {
				if call.Category == "" || o.BlockedResultCategories[call.Category] {
					return false
				}
				if call.ToolUseID != "" {
					known[call.ToolUseID] = true
				}
			}
			for _, result := range m.ToolResults {
				if !known[result.ToolUseID] {
					return false
				}
			}
		}
	}
	return true
}

func (s *RawProjectionStore) LoadAppendCheckpoint(ctx context.Context, m rawsync.CanonicalManifest) ([]byte, error) {
	if s.options.Content.ArchiveContent.OmitsToolContent() || s.options.Content.ToolResultImages != config.ToolResultImagesKeep {
		return nil, nil
	}
	if err := s.validateManifest(m); err != nil {
		return nil, err
	}
	var data []byte
	err := s.db.QueryRowContext(ctx, `SELECT append_checkpoint FROM raw_append_checkpoints WHERE checkpoint_source=$1 AND octet_length(append_checkpoint)<=$2`, s.checkpointKey(rawSourceID(m)), rawderive.MaxCheckpointBytes).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

// Eight slots bound retained data per tenant. Source heads serialize same-source
// writers. Concurrent misses can select the same victim, so only replace a
// slot whose owner is still the one observed during selection.
const checkpointSlots = 8

func (s *RawProjectionStore) storeCheckpoint(ctx context.Context, tx *sql.Tx, source string, data []byte) error {
	if len(data) == 0 {
		_, err := tx.ExecContext(ctx, `UPDATE raw_append_checkpoints SET append_checkpoint=NULL WHERE source_id=$1 AND append_checkpoint IS NOT NULL`, source)
		return err
	}
	_, err := tx.ExecContext(ctx, `WITH victim AS (
 SELECT n.slot,c.source_id,c.written_at FROM generate_series(1,$1::integer) AS n(slot)
 LEFT JOIN raw_append_checkpoints c ON c.slot=n.slot
 ORDER BY COALESCE(c.source_id=$2,false) DESC, (c.append_checkpoint IS NULL) DESC,c.written_at,n.slot LIMIT 1
 )
 INSERT INTO raw_append_checkpoints(slot,source_id,checkpoint_source,append_checkpoint,written_at)
 SELECT slot,$2,$3,$4,clock_timestamp() FROM victim
 ON CONFLICT(slot) DO UPDATE SET source_id=excluded.source_id,checkpoint_source=excluded.checkpoint_source,
 append_checkpoint=excluded.append_checkpoint,written_at=excluded.written_at
 WHERE (raw_append_checkpoints.source_id,raw_append_checkpoints.written_at)=(SELECT source_id,written_at FROM victim)`, checkpointSlots, source, s.checkpointKey(source), data)
	return err
}

// Retained revisions remain immutable. The marker fails closed in a legacy
// gob reader. Every sixteenth revision starts a new self-contained chain.
const deltaMarker = "\x00AVD1"
const maxDeltaDepth = 15

type messagePrefix struct {
	id    string
	count int
}

// Gob assigns process-global type IDs on first encoding. Register the
// message graph before request order can influence persisted fingerprints.
func init() {
	if err := gob.NewEncoder(io.Discard).Encode(db.Message{}); err != nil {
		panic(err)
	}
}

// Include dialogue and tool state. Content revisions deliberately omit
// some derived fields, so a revision ID alone cannot authorize reuse.
func fingerprintMessages(messages []db.Message) ([]byte, error) {
	h := sha256.New()
	// Gob buffers each Encode. Stream one message at a time to avoid
	// allocating another transcript-sized buffer for the fingerprint.
	enc := gob.NewEncoder(h)
	for i := range messages {
		if err := enc.Encode(&messages[i]); err != nil {
			return nil, err
		}
		if err := enc.Encode(messages[i].DialogueText != nil); err != nil {
			return nil, err
		}
	}
	return h.Sum(binary.BigEndian.AppendUint64([]byte{0}, uint64(len(messages)))), nil
}

func encodeRevision(ctx context.Context, tx *sql.Tx, p ingest.PreparedSession, previous rawBranch, version string, full []byte) ([]byte, []byte, messagePrefix, error) {
	var prefix messagePrefix
	if parser.HostedAppends(parser.AgentType(p.Session.Agent)) == nil || len(p.Messages) == 0 {
		return full, nil, prefix, nil
	}
	fingerprint, err := fingerprintMessages(p.Messages)
	if err != nil {
		return nil, nil, prefix, err
	}
	if !previous.Active || previous.Version != version || previous.CapturedSession != previous.Session || len(previous.Session) != len("raw-row-")+64 {
		return full, fingerprint, prefix, nil
	}
	var prior []byte
	var canMove bool
	if err = tx.QueryRowContext(ctx, `SELECT message_fingerprint,has_column_privilege('messages','session_id','UPDATE') FROM raw_content_revisions WHERE session_id=$1 AND group_id=$2`, previous.Session, previous.Group).Scan(&prior, &canMove); err != nil {
		// Row-level security can hide the prior revision. Its fingerprint
		// is optional, so publish the new revision independently.
		if errors.Is(err, sql.ErrNoRows) {
			return full, fingerprint, prefix, nil
		}
		return nil, nil, prefix, err
	}
	if len(prior) != len(fingerprint) || prior[0] >= maxDeltaDepth {
		return full, fingerprint, prefix, nil
	}
	n := int(binary.BigEndian.Uint64(prior[1:]))
	if n <= 0 || n >= len(p.Messages) {
		return full, fingerprint, prefix, nil
	}
	digest, err := fingerprintMessages(p.Messages[:n])
	if err != nil {
		return nil, nil, prefix, err
	}
	if !bytes.Equal(prior[1:], digest[1:]) {
		return full, fingerprint, prefix, nil
	}
	p.Messages = p.Messages[n:]
	tail, err := encodeRawPayload(p)
	if err != nil {
		return nil, nil, prefix, err
	}
	fingerprint[0] = prior[0] + 1
	header := binary.BigEndian.AppendUint64([]byte(deltaMarker+previous.Session), uint64(n))
	// A least-privilege role may update dialogue but not message keys.
	if canMove {
		prefix = messagePrefix{previous.Session, n}
	}
	return append(header, tail...), fingerprint, prefix, nil
}

func decodeRevision(ctx context.Context, tx *sql.Tx, id string, data []byte) (ingest.PreparedSession, error) {
	const baseEnd = len(deltaMarker) + len("raw-row-") + 64
	var parts [][]db.Message
	var counts []int
	var result ingest.PreparedSession
	for bytes.HasPrefix(data, []byte(deltaMarker)) {
		if len(parts) >= maxDeltaDepth || len(data) <= baseEnd+8 {
			return result, errors.New("invalid raw revision chain")
		}
		base := string(data[len(deltaMarker):baseEnd])
		tail, err := decodeRawPayload(data[baseEnd+8:])
		if err != nil {
			return result, err
		}
		if len(parts) == 0 {
			result = tail
		}
		parts = append(parts, tail.Messages)
		counts = append(counts, int(binary.BigEndian.Uint64(data[baseEnd:])))
		if err := tx.QueryRowContext(ctx, `SELECT b.payload FROM raw_content_revisions a JOIN raw_content_revisions b ON a.group_id=b.group_id WHERE a.session_id=$1 AND b.session_id=$2`, id, base).Scan(&data); err != nil {
			return result, err
		}
		id = base
	}
	base, err := decodeRawPayload(data)
	if err != nil || len(parts) == 0 {
		return base, err
	}
	result.Messages = base.Messages
	for i := len(parts) - 1; i >= 0; i-- {
		if len(result.Messages) != counts[i] {
			return result, errors.New("inconsistent raw revision prefix")
		}
		result.Messages = append(result.Messages, parts[i]...)
	}
	return result, nil
}
