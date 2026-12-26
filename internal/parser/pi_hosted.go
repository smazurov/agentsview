package parser

import (
	"context"
	"strings"

	"github.com/tidwall/gjson"
	"go.kenn.io/agentsview/internal/timeutil"
)

type piAppend struct {
	singleTranscript
	plainIDs bool
}

// Pi links entries through metadata and tool results. The visible tree
// bypasses these entries, so its last parent differs from the raw leaf.
func (a piAppend) Check(ctx context.Context, path string, r ParseResult, _ *HostedAppendProof) *HostedAppendProof {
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
	p := &HostedAppendProof{Cwd: r.Session.Cwd, Ordinal: len(r.Messages)}
	byID := map[string]*ParsedMessage{}
	for i := range r.Messages {
		m := &r.Messages[i]
		id, _, ok := strings.Cut(m.SourceUUID, "@")
		if ok == a.plainIDs || id == "" {
			return nil
		}
		byID[id] = m
	}
	for scan.Scan() {
		if ctx.Err() != nil || !gjson.ValidBytes(scan.Bytes()) {
			return nil
		}
		row := gjson.ParseBytes(scan.Bytes())
		id := row.Get("id").Str
		if id == "" || strings.Contains(id, "@") || row.Get("parentId").Str != p.Parent {
			return nil
		}
		p.Parent = id
		if piMetadata(row, p) {
			continue
		}
		switch row.Get("type").Str {
		case "message", "compaction":
			if role := row.Get("message.role").Str; row.Get("type").Str == "message" && role != "assistant" && role != "user" && role != "bashExecution" {
				continue
			}
			m, ok := byID[id]
			if !ok {
				p.Visible = ""
				continue
			}
			if m.Role == RoleAssistant && m.Model != "" {
				p.Model = m.Model
			}
			p.Visible = m.SourceUUID
		}
	}
	if p.Visible == "" || r.Session.File.Hash == "" {
		return nil
	}
	return scan.finish(p, &r.Session.File)
}

func (a piAppend) Resume(ctx context.Context, path string, p HostedAppendProof) (ParseResult, *HostedAppendProof) {
	var r ParseResult
	scan := openAppendStream(path, &p)
	if scan == nil {
		return r, nil
	}
	defer scan.file.Close()
	if p.Visible == "" {
		return r, nil
	}
	for scan.Scan() {
		line := scan.Text()
		row := gjson.Parse(line)
		id := row.Get("id").Str
		if ctx.Err() != nil || !gjson.Valid(line) || id == "" || strings.Contains(id, "@") || row.Get("parentId").Str != p.Parent {
			return r, nil
		}
		p.Parent = id
		if piMetadata(row, &p) {
			continue
		}
		if row.Get("type").Str != "message" {
			return r, nil
		}
		role := row.Get("message.role").Str
		var rows []ParsedMessage
		switch role {
		case "toolResult":
			if row.Get("message.toolCallId").Str == "" {
				return r, nil
			}
			rows = []ParsedMessage{*parsePiToolResultMessage(line, p.Ordinal, id, p.Visible)}
		case "user", "assistant":
			rows = parsePiConversation(ctx, line, role, p.Ordinal, &p.Model, p.Effort, id, p.Visible, p.Cwd)
		default:
			return r, nil
		}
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
		if m.Timestamp.IsZero() || m.SourceUUID != id {
			return r, nil
		}
		if !a.plainIDs {
			m.SourceUUID += "@" + timeutil.Format(m.Timestamp)
		}
		r.Messages = append(r.Messages, m)
		if role != "toolResult" {
			p.Visible = m.SourceUUID
		}
		p.Ordinal++
	}
	if scan.info.Size() == 0 {
		return r, nil
	}
	return r, scan.finish(&p, &r.Session.File)
}

func (a piAppend) Join(ctx context.Context, base *ParseResult, tail ParseResult, p HostedAppendProof) bool {
	seen := map[string]bool{}
	for _, set := range [][]ParsedMessage{base.Messages, tail.Messages} {
		for _, m := range set {
			id, _, ok := strings.Cut(m.SourceUUID, "@")
			if ok == a.plainIDs || seen[id] {
				return false
			}
			seen[id] = true
		}
	}
	return joinTranscript(ctx, base, tail, p)
}

func piMetadata(row gjson.Result, p *HostedAppendProof) bool {
	switch row.Get("type").Str {
	case "model_change":
		if model := row.Get("modelId").Str; model != "" {
			p.Model = model
		}
	case "thinking_level_change":
		if level := row.Get("thinkingLevel").Str; level != "" {
			p.Effort = level
		}
	case "custom":
	default:
		return false
	}
	return true
}
