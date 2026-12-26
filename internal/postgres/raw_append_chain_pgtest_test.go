//go:build pgtest

package postgres

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/money"
	"go.kenn.io/agentsview/internal/parser"
)

func TestRawProjectionAppendChain(t *testing.T) {
	for _, agent := range []parser.AgentType{parser.AgentClaude, parser.AgentCodex, parser.AgentPi, parser.AgentGemini, parser.AgentHermes} {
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
			if parser.HostedAppends(agent) == nil {
				require.Nil(t, saved)
			} else {
				require.Equal(t, []byte("checkpoint"), saved)
			}
		}
		var id string
		var data []byte
		require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT s.id,c.payload FROM sessions s JOIN raw_content_revisions c ON s.raw_group_id=c.group_id AND s.raw_content_revision=c.content_revision WHERE s.provenance_kind='raw'`).Scan(&id, &data))
		require.Equal(t, i > 0 && i <= maxDeltaDepth, bytes.HasPrefix(data, []byte(deltaMarker)), "generation %d", i)
		tx, err := f.runtime.BeginTx(ctx, nil)
		require.NoError(t, err)
		payload, err := loadCurrentRawPayload(ctx, tx, id)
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

func TestRawProjectionAppendRewind(t *testing.T) {
	t.Parallel()
	f := newProjectionFixture(t)
	ctx := t.Context()
	parent := ""
	project := func(label string, extra bool) string {
		t.Helper()
		m, receipt := f.accept(t, "device-a", label, parent)
		parent = receipt.Receipt
		outcome := projectionOutcome("same prompt")
		r := &outcome.Outcome.Results[0].Result
		if extra {
			r.Messages = append(r.Messages, deferralReply())
			r.UsageEvents = append(r.UsageEvents, parser.ParsedUsageEvent{Source: "turn", Model: "synthetic-model", InputTokens: 13, OutputTokens: 8})
		}
		require.NoError(t, f.sink.Project(ctx, f.lease(t, m), m, outcome))
		var id string
		var msgs, usage, calls int
		require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT s.id,
 (SELECT count(*) FROM messages WHERE session_id=s.id),
 (SELECT count(*) FROM usage_events WHERE session_id=s.id),
 (SELECT count(*) FROM tool_calls WHERE session_id=s.id)
 FROM sessions s JOIN raw_session_branches b ON b.session_id=s.id
 JOIN session_sources src ON src.physical_session_id=s.id AND src.session_id=b.captured_session_id
 JOIN raw_content_revisions r ON r.session_id=b.captured_session_id
 WHERE b.active AND r.content_revision=s.raw_content_revision AND b.content_revision=s.raw_content_revision`).Scan(&id, &msgs, &usage, &calls))
		want := 2
		if extra {
			want++
		}
		require.Equal(t, want, msgs)
		require.Equal(t, want-1, usage)
		require.Equal(t, 1, calls)
		return id
	}
	first := project("start", false)
	require.Equal(t, first, project("append", true))
	require.Equal(t, first, project("rewind", false))
}

// Compare persisted facts, including changes to earlier tool observations,
// against a cold publication of the identical capture.
func TestRawProjectionAppendFacts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	publish := func(resume bool) map[string]string {
		t.Helper()
		f := newProjectionFixture(t)
		parent := ""
		var first string
		for i := 0; i < 2; i++ {
			m, receipt := f.accept(t, "device-a", fmt.Sprint("turn-", i), parent)
			parent = receipt.Receipt
			outcome := projectionOutcome("inspect")
			r := &outcome.Outcome.Results[0].Result
			r.Messages[1].ToolCalls[0].ResultEvents = []parser.ParsedToolResultEvent{{ToolUseID: "call-1", Source: "tool_result", Status: "success", Content: "ok"}}
			if i > 0 {
				r.Messages = append(r.Messages, parser.ParsedMessage{Ordinal: 2, Role: parser.RoleAssistant, Content: "again", ToolCalls: []parser.ParsedToolCall{{ToolUseID: "call-2", ToolName: "Bash", Category: "Bash", InputJSON: `{"command":"true"}`, ResultEvents: []parser.ParsedToolResultEvent{{ToolUseID: "call-2", Source: "tool_result", Status: "success", Content: "done"}}}}})
				r.UsageEvents = append(r.UsageEvents, parser.ParsedUsageEvent{Source: "turn", Model: "synthetic-model", InputTokens: 13, OutputTokens: 8})
				if !resume {
					_, err := f.runtime.ExecContext(ctx, `UPDATE raw_content_revisions SET message_fingerprint=NULL`)
					require.NoError(t, err)
				}
			}
			require.NoError(t, f.sink.Project(ctx, f.lease(t, m), m, outcome))
			var id string
			require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT id FROM sessions WHERE provenance_kind='raw'`).Scan(&id))
			if i == 0 {
				first = id
			} else {
				require.Equal(t, resume, id == first)
			}
		}
		facts := map[string]string{}
		for _, table := range []string{"messages", "tool_calls", "tool_result_events", "usage_events"} {
			var rows string
			require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT jsonb_agg(fact ORDER BY fact)::text FROM (SELECT to_jsonb(t)-'tenant_id'-'session_id'-'id' AS fact FROM `+table+` t) facts`).Scan(&rows))
			facts[table] = rows
		}
		return facts
	}
	require.Equal(t, publish(false), publish(true))
}

func TestRawProjectionRestrictedAppendFallbacks(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"total", "unchanged total", "finding", "late result"} {
		t.Run(scenario, func(t *testing.T) {
			f := newProjectionFixture(t)
			ctx := t.Context()
			_, err := f.admin.ExecContext(ctx, `REVOKE DELETE ON session_plan_usage,session_usage_totals,secret_findings FROM "`+f.role+`";
 REVOKE UPDATE,DELETE ON messages,tool_calls FROM "`+f.role+`";
 GRANT UPDATE(dialogue_text,dialogue_is_content) ON messages TO "`+f.role+`";
 GRANT UPDATE(observed_outcome,observed_repeat,sequence_ending) ON tool_calls TO "`+f.role+`"`)
			require.NoError(t, err)
			var parent, previous string
			for i := 0; i < 2; i++ {
				m, receipt := f.accept(t, "device-a", fmt.Sprint("step-", i), parent)
				parent = receipt.Receipt
				outcome := projectionOutcome("inspect")
				r := &outcome.Outcome.Results[0].Result
				call := &r.Messages[1].ToolCalls[0]
				switch scenario {
				case "total", "unchanged total":
					r.Session.SessionTotal = &parser.ParsedSessionTotal{Source: "claude-cost-state", SubagentScope: "included", Cost: &money.Money{Microdollars: int64(42 + i)}}
					if scenario == "unchanged total" {
						r.Session.SessionTotal.Cost.Microdollars = 43
					}
				case "finding":
					call.InputJSON = `{"token":"AKIA7QHWN2DKR4FYPLJM"}`
				case "late result":
					if i > 0 {
						call.ResultEvents = []parser.ParsedToolResultEvent{{ToolUseID: call.ToolUseID, Source: "tool", Status: "completed", Content: "synthetic result"}}
					}
				}
				if i > 0 {
					r.Messages = append(r.Messages, deferralReply())
				}
				require.NoError(t, f.sink.Project(ctx, f.lease(t, m), m, outcome))
				var id string
				require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT id FROM sessions WHERE provenance_kind='raw'`).Scan(&id))
				if i > 0 {
					require.Equal(t, scenario == "finding" || scenario == "unchanged total", previous == id)
				}
				previous = id
			}
			var ok bool
			query := map[string]string{
				"total":           `SELECT cost_microdollars=43 FROM session_usage_totals WHERE session_id=$1`,
				"unchanged total": `SELECT cost_microdollars=43 FROM session_usage_totals WHERE session_id=$1`,
				"finding":         `SELECT count(*)=1 FROM secret_findings WHERE session_id=$1`,
				"late result":     `SELECT content='synthetic result' FROM tool_result_events WHERE session_id=$1`,
			}[scenario]
			require.NoError(t, f.runtime.QueryRowContext(ctx, query, previous).Scan(&ok))
			require.True(t, ok)
		})
	}
}
