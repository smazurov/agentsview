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
	"reflect"
	"slices"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"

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
	id       string
	count    int
	revision string
	usage    int
	messages []db.Message
}

// Gob assigns process-global type IDs on first encoding. Register the
// message graph before request order can influence persisted fingerprints.
func init() {
	enc := gob.NewEncoder(io.Discard)
	if err := enc.Encode(db.UsageEvent{}); err != nil {
		panic(err)
	}
	if err := enc.Encode(db.Message{}); err != nil {
		panic(err)
	}
}

// Include dialogue and tool state. Content revisions deliberately omit
// some derived fields, so a revision ID alone cannot authorize reuse.
func fingerprintMessages(messages []db.Message, prefix int) ([]byte, []byte, error) {
	h := sha256.New()
	var digest []byte
	// Gob buffers each Encode. Stream one message at a time to avoid
	// allocating another transcript-sized buffer for the fingerprint.
	enc := gob.NewEncoder(h)
	for i := range messages {
		if i == prefix && i > 0 {
			digest = h.Sum(nil)
		}
		if err := enc.Encode(&messages[i]); err != nil {
			return nil, nil, err
		}
		if err := enc.Encode(messages[i].DialogueText != nil); err != nil {
			return nil, nil, err
		}
	}
	return h.Sum(binary.BigEndian.AppendUint64([]byte{0}, uint64(len(messages)))), digest, nil
}

func encodeRevision(ctx context.Context, tx *sql.Tx, p ingest.PreparedSession, previous rawBranch, version string) ([]byte, []byte, messagePrefix, error) {
	var prefix messagePrefix
	full := func(digest []byte) ([]byte, []byte, messagePrefix, error) {
		data, err := encodeRawPayload(p)
		return data, digest, prefix, err
	}
	if len(p.Messages) == 0 {
		return full(nil)
	}
	var prior []byte
	if previous.Active && previous.Version == version && previous.CapturedSession == rawRevisionID(previous.Group, previous.Revision) && len(previous.Session) == len("raw-row-")+64 {
		if err := tx.QueryRowContext(ctx, `SELECT message_fingerprint FROM raw_content_revisions WHERE session_id=$1 AND group_id=$2`, previous.CapturedSession, previous.Group).Scan(&prior); err != nil {
			// Row-level security can hide the prior revision. Its fingerprint
			// is optional, so publish the new revision independently.
			if !errors.Is(err, sql.ErrNoRows) {
				return nil, nil, prefix, err
			}
		}
	}
	n := 0
	// One depth byte followed by the count and digest of each prefix.
	const messageEnd = 1 + 8 + sha256.Size
	const usageEnd = messageEnd + 8 + sha256.Size
	if len(prior) == usageEnd && prior[0] <= maxDeltaDepth {
		n = int(binary.BigEndian.Uint64(prior[1:]))
	}
	fingerprint, digest, err := fingerprintMessages(p.Messages, n)
	if err != nil {
		return nil, nil, prefix, err
	}
	usageDigest, err := usageFingerprint(p.UsageEvents)
	if err != nil {
		return nil, nil, prefix, err
	}
	fingerprint = append(binary.BigEndian.AppendUint64(fingerprint, uint64(len(p.UsageEvents))), usageDigest...)
	if digest == nil || !bytes.Equal(prior[9:messageEnd], digest) {
		return full(fingerprint)
	}
	usage := int(binary.BigEndian.Uint64(prior[messageEnd:]))
	if usage >= 0 && usage <= len(p.UsageEvents) {
		d, err := usageFingerprint(p.UsageEvents[:usage])
		if err != nil {
			return nil, nil, prefix, err
		}
		if bytes.Equal(d, prior[messageEnd+8:]) {
			prefix = messagePrefix{id: previous.Session, count: n, revision: previous.Revision, usage: usage}
		}
	}
	if prior[0] == maxDeltaDepth {
		return full(fingerprint)
	}
	if prefix.count > 0 {
		prefix.messages = p.Messages[:n:n]
	}
	p.Messages = p.Messages[n:]
	tail, err := encodeRawPayload(p)
	if err != nil {
		return nil, nil, prefix, err
	}
	fingerprint[0] = prior[0] + 1
	header := binary.BigEndian.AppendUint64([]byte(deltaMarker+previous.CapturedSession), uint64(n))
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

func usageFingerprint(events []db.UsageEvent) ([]byte, error) {
	h := sha256.New()
	enc := gob.NewEncoder(h)
	for i := range events {
		// Gob omits pointer fields whose target is zero.
		if err := enc.Encode([2]bool{events[i].MessageOrdinal != nil, events[i].Cost != nil}); err != nil {
			return nil, err
		}
		if err := enc.Encode(&events[i]); err != nil {
			return nil, err
		}
	}
	return h.Sum(nil), nil
}

// A retained revision has a permanent address. Its current materialization
// can keep the same physical key across verified appends.
func rawRevisionID(group, revision string) string {
	return "raw-row-" + rawDigest("row-v1", group, revision)
}

const rawPhysicalSQL = `SELECT s.id FROM sessions s JOIN raw_content_revisions r
 ON r.group_id=s.raw_group_id AND r.content_revision=s.raw_content_revision
 WHERE r.session_id=$1 AND s.raw_group_id<>''`

func currentRawID(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	var retained string
	err := tx.QueryRowContext(ctx, `SELECT r.session_id FROM sessions s JOIN raw_content_revisions r
 ON r.group_id=s.raw_group_id AND r.content_revision=s.raw_content_revision WHERE s.id=$1`, id).Scan(&retained)
	return retained, err
}

func loadCurrentRawPayload(ctx context.Context, tx *sql.Tx, id string) (ingest.PreparedSession, error) {
	retained, err := currentRawID(ctx, tx, id)
	if err != nil {
		return ingest.PreparedSession{}, err
	}
	return loadRawPayload(ctx, tx, retained)
}

func soleActiveBranch(branches []rawBranch) (rawBranch, bool) {
	var active rawBranch
	for _, b := range branches {
		if !b.Active {
			continue
		}
		if active.Active {
			return rawBranch{}, false
		}
		active = b
	}
	return active, active.Active
}

// Under the group lock, only a sole, visible capture can advance without
// recomputing the selection among independent copies.
func (s *RawProjectionStore) tryRawAppend(ctx context.Context, tx *sql.Tx, group string, fresh map[string][]byte, prefixes map[string]messagePrefix) (*rawEmbeddingChange, error) {
	branches, err := loadRawBranches(ctx, tx, "group_id", group)
	if err != nil {
		return nil, err
	}
	b, ok := soleActiveBranch(branches)
	if !ok {
		return nil, nil
	}
	prefix, ok := prefixes[b.CapturedSession]
	if !ok || b.CapturedSession != b.Session || fresh[b.Session] == nil {
		return nil, nil
	}
	overlays, err := loadRawOverlays(ctx, tx, group)
	if err != nil || overlays.boolean(b.ID, "excluded") {
		return nil, err
	}
	var eligible bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(
 SELECT 1 FROM sessions WHERE id=$1 AND raw_group_id=$2 AND raw_content_revision=$3
 AND provenance_kind='raw' AND data_version=$4
 AND NOT EXISTS(SELECT 1 FROM sessions WHERE raw_group_id=$2 AND raw_group_id<>'' AND id<>$1)
 AND (SELECT count(*) FROM messages WHERE session_id=$1)=$5
 AND (SELECT count(*) FROM usage_events WHERE session_id=$1)=$6)`, prefix.id, group, prefix.revision, db.CurrentMirrorDataVersion(), prefix.count, prefix.usage).Scan(&eligible)
	if err != nil || !eligible {
		return nil, err
	}
	p, err := loadRawAppendPayload(ctx, tx, b.Session, fresh[b.Session], prefix.messages)
	if err != nil {
		return nil, err
	}
	// Check every table before deleting anything. A later fallback must
	// still see the original session, including all its derived facts.
	var cleanup []string
	for _, table := range []string{"session_plan_usage", "session_usage_totals", "secret_findings", "friction_findings"} {
		var present, allowed bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM `+table+` WHERE session_id=$1),has_table_privilege($2,'DELETE')`, prefix.id, table).Scan(&present, &allowed)
		if err != nil {
			return nil, err
		}
		if present && !allowed {
			kept, err := retainRawFacts(ctx, tx, table, prefix.id, &p)
			if err != nil || !kept {
				return nil, err
			}
			continue
		}
		if present {
			cleanup = append(cleanup, table)
		}
	}
	for _, table := range cleanup {
		if _, err = tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE session_id=$1`, prefix.id); err != nil {
			return nil, err
		}
	}
	b.Session = prefix.id
	if err = s.writePayloadWithPrefix(ctx, tx, b.CapturedSession, group, b.Revision, p, prefix); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE raw_session_branches SET session_id=$1 WHERE branch_id=$2`, b.Session, b.ID); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, rawSourceProofAttachSQL, b.Session); err != nil {
		return nil, err
	}
	if err = s.materializeCuration(ctx, tx, group, b.Session, []rawBranch{b}); err != nil {
		return nil, err
	}
	return &rawEmbeddingChange{session: b.Session, revision: b.Revision, action: "reconcile"}, nil
}

// The standard role can add facts but cannot delete prior totals or findings.
// Remove already materialized inputs from the pending insert only after an
// exact match. Ordered findings can grow at the tail of a transcript.
func retainRawFacts(ctx context.Context, tx *sql.Tx, table, id string, p *ingest.PreparedSession) (bool, error) {
	switch table {
	case "session_plan_usage":
		old, err := db.ScanSessionPlanUsage(tx.QueryRowContext(ctx, `SELECT `+planUsageColumns+` FROM session_plan_usage WHERE session_id=$1`, id).Scan)
		if err != nil || !reflect.DeepEqual(old, p.PlanUsage) {
			return false, err
		}
		p.PlanUsage = nil
	case "session_usage_totals":
		old, err := db.ScanSessionUsageTotal(tx.QueryRowContext(ctx, `SELECT `+sessionUsageTotalColumns+` FROM session_usage_totals WHERE session_id=$1`, id).Scan)
		if err != nil {
			return false, err
		}
		a, err := db.SessionUsageTotalFingerprint(old)
		if err != nil {
			return false, err
		}
		b, err := db.SessionUsageTotalFingerprint(p.SessionTotal)
		if err != nil || a != b {
			return false, err
		}
		p.SessionTotal = nil
	case "secret_findings":
		rows, err := tx.QueryContext(ctx, `SELECT rule_name,confidence,location_kind,message_ordinal,call_index,event_index,
 match_start,match_end,match_index,redacted_match,rules_version FROM secret_findings WHERE session_id=$1 ORDER BY id`, id)
		if err != nil {
			return false, err
		}
		defer rows.Close()
		for rows.Next() {
			if len(p.Findings) == 0 {
				return false, nil
			}
			var f db.SecretFinding
			if err = rows.Scan(&f.RuleName, &f.Confidence, &f.LocationKind, &f.MessageOrdinal, &f.CallIndex, &f.EventIndex, &f.MatchStart, &f.MatchEnd, &f.MatchIndex, &f.RedactedMatch, &f.RulesVersion); err != nil {
				return false, err
			}
			next := p.Findings[0]
			next.SessionID = ""
			next.RedactedMatch = sanitizePG(next.RedactedMatch)
			if !reflect.DeepEqual(f, next) {
				return false, nil
			}
			p.Findings = p.Findings[1:]
		}
		if err = rows.Err(); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	return true, nil
}

// BorrowsParsedManifest allows the worker to reuse its last parsed result.
// Projection converts parser input into independently owned database rows.
func (*RawProjectionStore) BorrowsParsedManifest() {}
