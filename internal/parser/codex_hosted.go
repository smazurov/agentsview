package parser

import (
	"context"
	"errors"

	"github.com/tidwall/gjson"
)

type codexAppend struct{ singleTranscript }

func (codexAppend) Check(_ context.Context, _ string, r ParseResult, _ *HostedAppendProof) *HostedAppendProof {
	if !eligibleTranscript(r) || r.Session.CodexFork != nil || len(r.Checkpoint) == 0 || len(r.CheckpointHashState) == 0 {
		return nil
	}
	return &HostedAppendProof{Ordinal: len(r.Messages), Cursor: r.Checkpoint, HashState: r.CheckpointHashState}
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
			role := row.Get("payload.role").Str
			kind := row.Get("payload.type")
			if !gjson.Valid(line) || row.Get("type").Str != "response_item" || (kind.Exists() && kind.Str != "message") || (role != "user" && role != "assistant") {
				return 0, errors.New("codex append requires full replay")
			}
			count++
			consume(line)
		}
		return scan.info.Size(), scan.Err()
	}
	provider, _ := NewProvider(AgentCodex, ProviderConfig{})
	delta, err := provider.(*codexProvider).parseSessionFromWithSources(ctx, path, 0, p.Ordinal, false, scan.info, read,
		func() (codexIncrementalSeed, error) { return codexIncrementalSeed{codexCursorState: seed}, nil }, codexStoredUsageTargets{})
	if err != nil || count == 0 || len(delta.messages) != count || len(delta.toolCallUpdates) != 0 || len(delta.messageUsageUpdates) != 0 {
		return r, nil
	}
	p.Cursor, err = delta.cursor.MarshalBinary()
	if err != nil {
		return r, nil
	}
	p.Ordinal += count
	r.Messages = delta.messages
	r.Session.UserMessageCount = codexProviderUserMessageCount(r.Messages)
	r.Session.TerminationStatus = classifyCodexTermination(delta.cursor.lastTaskEvent)
	return r, scan.finish(&p, &r.Session.File)
}

func (codexAppend) Join(ctx context.Context, base *ParseResult, tail ParseResult, p HostedAppendProof) bool {
	if !joinTranscript(ctx, base, tail, p) {
		return false
	}
	base.Session.TerminationStatus = tail.Session.TerminationStatus
	base.Checkpoint = p.Cursor
	base.CheckpointHashState = p.HashState
	return true
}
