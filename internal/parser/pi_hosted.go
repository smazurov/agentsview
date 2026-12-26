package parser

import (
	"context"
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
	scan := openAppendStream(path, nil)
	if scan == nil {
		return nil
	}
	defer scan.file.Close()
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
	if p.Ordinal != len(r.Messages) || r.Session.File.Hash == "" {
		return nil
	}
	return scan.finish(p, &r.Session.File)
}

func piContinuation(row gjson.Result, parent string) bool {
	role := row.Get("message.role").Str
	id := row.Get("id").Str
	return gjson.Valid(row.Raw) && row.Get("type").Str == "message" && id != "" && !strings.Contains(id, "@") && row.Get("parentId").Str == parent && (role == "assistant" || role == "user")
}

func (piAppend) Resume(ctx context.Context, path string, p HostedAppendProof) (ParseResult, *HostedAppendProof) {
	var r ParseResult
	scan := openAppendStream(path, &p)
	if scan == nil {
		return r, nil
	}
	defer scan.file.Close()
	for scan.Scan() {
		line := scan.Text()
		row := gjson.Parse(line)
		if ctx.Err() != nil || !piContinuation(row, p.Parent) {
			return r, nil
		}
		id := row.Get("id").Str
		role := row.Get("message.role").Str
		rows := parsePiConversation(ctx, line, role, p.Ordinal, &p.Model, "", id, p.Parent, p.Cwd)
		if len(rows) != 1 {
			return r, nil
		}
		m := rows[0]
		if role == "user" {
			if !piCountsUser(m) {
				return r, nil
			}
			r.Session.UserMessageCount++
		}
		if m.Timestamp.IsZero() || m.SourceUUID != id || m.HasToolUse || len(m.ToolResults) > 0 {
			return r, nil
		}
		m.SourceUUID += "@" + timeutil.Format(m.Timestamp)
		r.Messages = append(r.Messages, m)
		p.Parent = id
		p.Ordinal++
	}
	if len(r.Messages) == 0 {
		return r, nil
	}
	return r, scan.finish(&p, &r.Session.File)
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
