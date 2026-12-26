package parser

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"io"
	"os"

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
	h := sha256.New()
	if seed.UnmarshalBinary(p.Cursor) != nil || h.(encoding.BinaryUnmarshaler).UnmarshalBinary(p.HashState) != nil {
		return r, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return r, nil
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return r, nil
	}
	scan := appendScanner(io.TeeReader(f, h))
	count := 0
	for scan.Scan() {
		row := gjson.ParseBytes(scan.Bytes())
		role := row.Get("payload.role").Str
		if ctx.Err() != nil || !gjson.ValidBytes(scan.Bytes()) || row.Get("type").Str != "response_item" || (row.Get("payload.type").Exists() && row.Get("payload.type").Str != "message") || (role != "user" && role != "assistant") {
			return r, nil
		}
		count++
	}
	if scan.Err() != nil || count == 0 {
		return r, nil
	}
	provider, ok := NewProvider(AgentCodex, ProviderConfig{})
	if !ok {
		return r, nil
	}
	delta, err := provider.(*codexProvider).parseSessionFromCheckpoint(ctx, path, 0, p.Ordinal, false, f, info, info.Size(), seed, codexStoredUsageTargets{})
	if err != nil || delta.consumedBytes != info.Size() || len(delta.messages) != count || len(delta.toolCallUpdates) != 0 || len(delta.messageUsageUpdates) != 0 {
		return r, nil
	}
	p.Cursor, err = delta.cursor.MarshalBinary()
	if err != nil {
		return r, nil
	}
	p.HashState, err = h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return r, nil
	}
	p.Ordinal += count
	r.Messages = delta.messages
	r.Session.File = FileInfo{Size: info.Size(), Mtime: info.ModTime().UnixNano(), Hash: hex.EncodeToString(h.Sum(nil))}
	r.Session.UserMessageCount = codexProviderUserMessageCount(r.Messages)
	r.Session.TerminationStatus = classifyCodexTermination(delta.cursor.lastTaskEvent)
	return r, &p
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
