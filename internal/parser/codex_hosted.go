package parser

import (
	"context"
	"errors"

	"github.com/tidwall/gjson"
)

type codexAppend struct{}

func (codexAppend) AcceptSource(_ bool, _ int) bool { return true }

// Mirror the collecting sink's backward scan across the checkpoint boundary.
func codexTargets(p *HostedAppendProof, messages []ParsedMessage) {
	p.Pending, p.Reasoning = nil, nil
	newer := false
	for i := len(messages) - 1; i >= 0; i-- {
		m := &messages[i]
		if m.Role == RoleUser {
			break
		}
		if m.Role != RoleAssistant || m.IsSystem || m.SourceSubtype == SourceSubtypeCodexPatchEvent {
			continue
		}
		if m.TokenUsage == nil {
			if !codexReasoningOnly(m) {
				p.Pending = new(m.Ordinal)
				break
			}
			if !newer {
				p.Reasoning = new(m.Ordinal)
			}
		}
		newer = true
	}
}

func (codexAppend) Check(_ context.Context, _ string, r ParseResult, _ *HostedAppendProof) *HostedAppendProof {
	if !eligibleTranscript(r) || r.Session.CodexFork != nil || len(r.Checkpoint) == 0 || len(r.CheckpointHashState) == 0 {
		return nil
	}
	p := &HostedAppendProof{Ordinal: len(r.Messages), Cursor: r.Checkpoint, HashState: r.CheckpointHashState}
	codexTargets(p, r.Messages)
	return p
}

// Feed the native incremental parser only new records. Metadata and events
// can revise previously committed turns or change the session's identity.
func (codexAppend) Resume(ctx context.Context, path string, p HostedAppendProof) (ParseResult, *HostedAppendProof) {
	var r ParseResult
	var seed codexCursorState
	if seed.UnmarshalBinary(p.Cursor) != nil {
		return r, nil
	}
	scan := openAppendStream(path, &p)
	if scan == nil {
		return r, nil
	}
	defer scan.file.Close()
	count := 0
	read := func(consume func(string)) (int64, error) {
		for scan.Scan() {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			line := scan.Text()
			row := gjson.Parse(line)
			if !gjson.Valid(line) || !codexAppendRecord(row) {
				return 0, errors.New("codex append requires full replay")
			}
			count++
			consume(line)
		}
		return scan.info.Size(), scan.Err()
	}
	provider, _ := NewProvider(AgentCodex, ProviderConfig{})
	delta, err := provider.(*codexProvider).parseSessionFromWithSources(ctx, path, 0, p.Ordinal, false, scan.info, read,
		func() (codexIncrementalSeed, error) { return codexIncrementalSeed{codexCursorState: seed}, nil }, codexStoredUsageTargets{pending: p.Pending, reasoning: p.Reasoning, exact: true})
	if err != nil || count == 0 {
		return r, nil
	}
	p.Cursor, err = delta.cursor.MarshalBinary()
	if err != nil {
		return r, nil
	}
	p.Ordinal += len(delta.messages)
	p.Usage = delta.messageUsageUpdates
	p.ToolUpdates = delta.toolCallUpdates
	r.Messages = delta.messages
	r.Session.EndedAt = delta.endedAt
	r.Session.UserMessageCount = codexProviderUserMessageCount(r.Messages)
	r.Session.TerminationStatus = classifyCodexTermination(delta.cursor.lastTaskEvent)
	return r, scan.finish(&p, &r.Session.File)
}

func (codexAppend) Join(ctx context.Context, base *ParseResult, tail ParseResult, p HostedAppendProof) bool {
	mtime := max(base.Session.File.Mtime, tail.Session.File.Mtime)
	if !joinTranscript(ctx, base, tail, p) {
		return false
	}
	for _, u := range p.ToolUpdates {
		if !u.TargetKnown || u.MessageOrdinal < 0 || u.MessageOrdinal >= len(base.Messages)-len(tail.Messages) {
			return false
		}
		calls := base.Messages[u.MessageOrdinal].ToolCalls
		if u.CallIndex < 0 || u.CallIndex >= len(calls) || calls[u.CallIndex].ToolUseID != u.ToolUseID {
			return false
		}
		call := &calls[u.CallIndex]
		for _, event := range u.ResultEvents {
			if event.AgentID != "" || event.ToolUseID != u.ToolUseID {
				return false
			}
			if !hasEquivalentCallResultEvent(call.ResultEvents, event) {
				call.ResultEvents = append(call.ResultEvents, event)
			}
		}
	}
	for _, u := range p.Usage {
		if u.Ordinal < 0 || u.Ordinal >= len(base.Messages)-len(tail.Messages) {
			return false
		}
		m := &base.Messages[u.Ordinal]
		if m.TokenUsage != nil || m.Role != RoleAssistant {
			return false
		}
		m.TokenUsage, m.ContextTokens, m.OutputTokens = u.TokenUsage, u.ContextTokens, u.OutputTokens
		m.HasContextTokens, m.HasOutputTokens = u.HasContextTokens, u.HasOutputTokens
		if accumulateMessageTokenUsageContext(ctx, &base.Session, base.Messages[u.Ordinal:u.Ordinal+1]) != nil {
			return false
		}
	}
	if !tail.Session.EndedAt.IsZero() {
		base.Session.EndedAt = tail.Session.EndedAt
	}
	base.Session.File.Mtime = mtime
	base.Session.TerminationStatus = tail.Session.TerminationStatus
	base.Checkpoint = p.Cursor
	base.CheckpointHashState = p.HashState
	return true
}

func codexAppendRecord(row gjson.Result) bool {
	kind := row.Get("payload.type").Str
	switch row.Get("type").Str {
	case "response_item":
		switch kind {
		case "message", "":
			role := row.Get("payload.role").Str
			return role == "assistant" || role == "user" || role == "developer"
		case "custom_tool_call", "function_call", "function_call_output", "custom_tool_call_output":
			return row.Get("payload.call_id").Str != ""
		case "reasoning":
			return true
		}
	case "event_msg":
		switch kind {
		case "token_count", "item_completed", "task_started", "task_complete", "turn_aborted", "agent_message", "agent_reasoning", "user_message":
			return true
		}
	case "world_state", "token_usage_record", "turn_context":
		return true
	}
	return false
}
