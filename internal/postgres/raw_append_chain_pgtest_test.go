//go:build pgtest

package postgres

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
)

func TestRawProjectionAppendChain(t *testing.T) {
	for _, agent := range []parser.AgentType{parser.AgentClaude, parser.AgentCodex, parser.AgentPi} {
		t.Run(string(agent), func(t *testing.T) { testRawProjectionAppendChain(t, agent) })
	}
}

func testRawProjectionAppendChain(t *testing.T, agent parser.AgentType) {
	t.Parallel()
	f := newProjectionFixture(t)
	ctx := t.Context()
	// The standard runtime contract allows dialogue updates without key updates.
	_, err := f.admin.ExecContext(ctx, `REVOKE UPDATE ON messages FROM "`+f.role+`"; GRANT UPDATE(dialogue_text,dialogue_is_content) ON messages TO "`+f.role+`"`)
	require.NoError(t, err)
	parent := ""
	outcome := projectionOutcome("start")
	r := &outcome.Outcome.Results[0].Result
	r.Session.Agent = agent
	r.Session.ID = "chat"
	r.Session.SourceSessionID = "chat"
	r.Messages = r.Messages[:1]
	r.UsageEvents = nil
	for i := 0; i <= maxDeltaDepth+1; i++ {
		m, receipt := f.accept(t, "device-a", fmt.Sprintf("capture-%d", i), parent, agent)
		parent = receipt.Receipt
		r.Messages = append(r.Messages, parser.ParsedMessage{Ordinal: i + 1, Role: parser.RoleAssistant, Content: fmt.Sprintf("answer %d", i)})
		r.Session.MessageCount = len(r.Messages)
		require.NoError(t, f.sink.ProjectWithCheckpoint(ctx, f.lease(t, m), m, outcome, []byte("checkpoint")))
		if i == 0 {
			saved, err := f.sink.LoadAppendCheckpoint(ctx, m)
			require.NoError(t, err)
			require.Equal(t, []byte("checkpoint"), saved)
		}
		var id string
		var data []byte
		require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT s.id,c.payload FROM sessions s JOIN raw_content_revisions c ON s.id=c.session_id WHERE s.provenance_kind='raw'`).Scan(&id, &data))
		require.Equal(t, i > 0 && i <= maxDeltaDepth, bytes.HasPrefix(data, []byte(deltaMarker)), "generation %d", i)
		tx, err := f.runtime.BeginTx(ctx, nil)
		require.NoError(t, err)
		payload, err := loadRawPayload(ctx, tx, id)
		require.NoError(t, tx.Rollback())
		require.NoError(t, err)
		require.Len(t, payload.Messages, i+2)
		require.Equal(t, "start", payload.Messages[0].Content)
		require.Equal(t, fmt.Sprintf("answer %d", i), payload.Messages[i+1].Content)
		if i == maxDeltaDepth {
			f.sink.options.Content.ArchiveContent = config.ArchiveContentTranscripts
		}
	}
	var empty bool
	require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM raw_append_checkpoints WHERE append_checkpoint IS NOT NULL)`).Scan(&empty))
	require.True(t, empty)
}

func TestCheckpointSlots(t *testing.T) {
	f := newProjectionFixture(t)
	ctx := t.Context()
	write := func(source string, data []byte) {
		t.Helper()
		tx, err := f.runtime.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		require.NoError(t, f.sink.storeCheckpoint(ctx, tx, source, data))
		require.NoError(t, tx.Commit())
	}
	a, _ := f.accept(t, "device-a", "first", "")
	b, _ := f.accept(t, "device-b", "second", "")
	check := func() {
		t.Helper()
		data, err := f.sink.LoadAppendCheckpoint(ctx, a)
		require.NoError(t, err)
		require.Equal(t, []byte("first"), data)
	}
	write(rawSourceID(a), []byte("first"))
	write(rawSourceID(b), []byte("second"))
	check()
	write(rawSourceID(b), nil)
	check()
	for i := 0; i < checkpointSlots-1; i++ {
		write(fmt.Sprint(i), []byte("other"))
	}
	check()
	write("overflow", []byte("last"))
	data, err := f.sink.LoadAppendCheckpoint(ctx, a)
	require.NoError(t, err)
	require.Empty(t, data)
	var count int
	require.NoError(t, f.runtime.QueryRowContext(ctx, "SELECT count(*) FROM raw_append_checkpoints").Scan(&count))
	require.Equal(t, checkpointSlots, count)
}
