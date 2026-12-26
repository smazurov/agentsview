package parser

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"io"
	"os"
	"strings"

	"github.com/tidwall/gjson"
	"go.kenn.io/agentsview/internal/timeutil"
)

type piAppend struct{ singleTranscript }

// Only a linear V2 transcript has a single visible parent and no hidden
// metadata rows whose model, effort or lineage would need replay.
func (piAppend) Check(ctx context.Context, path string, r ParseResult, _ *HostedAppendProof) *HostedAppendProof {
	if !eligibleTranscript(r) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	h := sha256.New()
	scan := appendScanner(io.TeeReader(f, h))
	if !scan.Scan() {
		return nil
	}
	header := gjson.ParseBytes(scan.Bytes())
	if header.Get("type").Str != "session" || header.Get("id").Str == "" || header.Get("parentSession").Exists() {
		return nil
	}
	p := &HostedAppendProof{Cwd: r.Session.Cwd}
	for scan.Scan() {
		if ctx.Err() != nil || p.Ordinal >= len(r.Messages) {
			return nil
		}
		row := gjson.ParseBytes(scan.Bytes())
		m := r.Messages[p.Ordinal]
		id := row.Get("id").Str
		if !piContinuation(row, p.Parent) || m.SourceUUID != id+"@"+timeutil.Format(m.Timestamp) || m.Timestamp.IsZero() {
			return nil
		}
		if m.Role == RoleAssistant && m.Model != "" {
			p.Model = m.Model
		}
		p.Parent = id
		p.Ordinal++
	}
	if scan.Err() != nil || p.Ordinal != len(r.Messages) {
		return nil
	}
	if hex.EncodeToString(h.Sum(nil)) != r.Session.File.Hash {
		return nil
	}
	p.HashState, err = h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return nil
	}
	return p
}

func piContinuation(row gjson.Result, parent string) bool {
	role := row.Get("message.role").Str
	id := row.Get("id").Str
	return gjson.Valid(row.Raw) && row.Get("type").Str == "message" && id != "" && !strings.Contains(id, "@") && row.Get("parentId").Str == parent && (role == "assistant" || role == "user")
}

func (piAppend) Resume(ctx context.Context, path string, p HostedAppendProof) (ParseResult, *HostedAppendProof) {
	var r ParseResult
	f, err := os.Open(path)
	if err != nil {
		return r, nil
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return r, nil
	}
	r.Session.File = FileInfo{Size: info.Size(), Mtime: info.ModTime().UnixNano()}
	h := sha256.New()
	if h.(encoding.BinaryUnmarshaler).UnmarshalBinary(p.HashState) != nil {
		return r, nil
	}
	scan := appendScanner(io.TeeReader(f, h))
	for scan.Scan() {
		line := scan.Text()
		row := gjson.Parse(line)
		if ctx.Err() != nil || !piContinuation(row, p.Parent) {
			return r, nil
		}
		id := row.Get("id").Str
		var m ParsedMessage
		if row.Get("message.role").Str == "user" {
			rows := parsePiUserMessages(line, p.Ordinal, id, p.Parent)
			if len(rows) != 1 || rows[0].IsSystem || rows[0].SourceSubtype == SourceSubtypeToolResult {
				return r, nil
			}
			m = rows[0]
			r.Session.UserMessageCount++
		} else {
			msg := parsePiAssistantMessage(ctx, line, p.Ordinal, p.Model, "", id, p.Parent, p.Cwd)
			if msg == nil {
				return r, nil
			}
			m = *msg
			if m.Model != "" {
				p.Model = m.Model
			}
		}
		if m.Timestamp.IsZero() || m.SourceUUID != id || m.HasToolUse || len(m.ToolResults) > 0 {
			return r, nil
		}
		m.SourceUUID += "@" + timeutil.Format(m.Timestamp)
		r.Messages = append(r.Messages, m)
		p.Parent = id
		p.Ordinal++
	}
	if scan.Err() != nil {
		return r, nil
	}
	p.HashState, err = h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return r, nil
	}
	r.Session.File.Hash = hex.EncodeToString(h.Sum(nil))
	return r, &p
}

func (piAppend) Join(ctx context.Context, base *ParseResult, tail ParseResult, p HostedAppendProof) bool {
	seen := map[string]bool{}
	parent := ""
	for _, set := range [][]ParsedMessage{base.Messages, tail.Messages} {
		for i, m := range set {
			id, _, ok := strings.Cut(m.SourceUUID, "@")
			rawParent, _, _ := strings.Cut(parent, "@")
			if !ok || seen[id] || m.SourceParentUUID != parent && m.SourceParentUUID != rawParent {
				return false
			}
			seen[id] = true
			set[i].SourceParentUUID = parent
			parent = m.SourceUUID
		}
	}
	return joinTranscript(ctx, base, tail, p)
}
