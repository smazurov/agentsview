package parser

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

type claudeAppend struct{}

func (claudeAppend) AcceptSource(bound bool, _ int) bool { return bound }

func (claudeAppend) Check(ctx context.Context, path string, r ParseResult, prefix *HostedAppendProof) *HostedAppendProof {
	s := r.Session
	if s.Agent != AgentClaude || s.IsTruncated || s.MalformedLines != 0 || len(r.Messages) == 0 || s.MessageCount != len(r.Messages) || s.ParentSessionID != "" || s.RelationshipType != "" || s.ClaudeLinearParse == nil || len(s.ClaudeSubagentSources) != 0 {
		return nil
	}
	if prefix == nil && (s.FirstMessage == "" || s.UserMessageCount == 0) {
		return nil
	}
	scanner := openAppendStream(path, prefix)
	if scanner == nil {
		return nil
	}
	defer scanner.file.Close()
	proof := new(HostedAppendProof)
	if prefix == nil && *s.ClaudeLinearParse {
		if s.File.Hash == "" || s.SessionKind != "" || s.Entrypoint == "sdk-cli" {
			return nil
		}
		proof.Linear = &ClaudeLinearCheckpoint{
			Name: s.SessionName, Entrypoint: s.Entrypoint, Label: s.AgentLabel, Cwd: s.Cwd,
			Branch: s.GitBranch, Version: s.SourceVersion, ID: s.SourceSessionID,
			Timestamp: r.Messages[len(r.Messages)-1].Timestamp,
		}
		for scanner.Scan() {
			if ctx.Err() != nil {
				return nil
			}
			proof.Linear.observe(gjson.ParseBytes(scanner.Bytes()))
		}
		proof.Ordinal = len(r.Messages)
		return scanner.finish(proof, &s.File)
	}
	i := 0
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		line := scanner.Bytes()
		kind := gjson.GetBytes(line, "type").Str
		if prefix == nil {
			switch kind {
			case "progress", "file-history-snapshot", "ai-title", "custom-title", "cost-state", "pr-link", "queue-operation", "agent-setting":
				continue
			}
		}
		if (kind != "user" && kind != "assistant") || i >= len(r.Messages) {
			return nil
		}
		msg := r.Messages[i]
		if msg.SourceUUID == "" || msg.IsSystem || msg.IsSidechain || msg.Ordinal != i || gjson.GetBytes(line, "uuid").Str != msg.SourceUUID || gjson.GetBytes(line, "parentUuid").Str != msg.SourceParentUUID {
			return nil
		}
		if i == 0 {
			proof.Parent = msg.SourceParentUUID
		} else if msg.SourceParentUUID != r.Messages[i-1].SourceUUID {
			return nil
		}
		if prefix != nil && !plainClaudeAppend(line, s.ID, msg) {
			return nil
		}
		i++
	}
	if i != len(r.Messages) {
		return nil
	}
	if prefix == nil {
		if proof.Parent != "" || s.File.Hash == "" {
			return nil
		}
		return scanner.finish(proof, &s.File)
	}
	return scanner.finish(proof, &FileInfo{})
}

func plainClaudeAppend(line []byte, id string, msg ParsedMessage) bool {
	// New provider metadata, rewinds, hooks and tool results can affect
	// previously published rows. Let the full parser decide their meaning.
	var fields map[string]jsontext.Value
	if json.Unmarshal(line, &fields) != nil {
		return false
	}
	for key := range fields {
		switch key {
		case "type", "uuid", "parentUuid", "timestamp", "sessionId", "message", "requestId", "isSidechain", "cwd", "version", "gitBranch", "entrypoint", "userType", "promptId", "promptSource", "permissionMode":
		default:
			return false
		}
	}
	if _, ok := fields["sessionId"]; ok && gjson.GetBytes(line, "sessionId").Str != id {
		return false
	}
	if msg.Timestamp.IsZero() || gjson.GetBytes(line, "message.content").Type != gjson.String && !gjson.GetBytes(line, "message.content").IsArray() {
		return false
	}
	if msg.HasToolUse || len(msg.ToolResults) > 0 || len(msg.ToolCalls) > 0 || len(msg.DirectSkills) > 0 || msg.IsCompactBoundary || strings.HasPrefix(strings.TrimSpace(msg.Content), "<") {
		return false
	}
	return true
}

// Join builds the same complete snapshot the hosted publisher
// accepts. Never mutate the prefix until all cross-boundary checks pass.
func (claudeAppend) Join(ctx context.Context, base *ParseResult, tail ParseResult, proof HostedAppendProof) bool {
	s, t := &base.Session, tail.Session
	if proof.Linear != nil {
		if s.ClaudeLinearParse == nil || !*s.ClaudeLinearParse || len(tail.Messages) == 0 || proof.Ordinal != len(base.Messages)+len(tail.Messages) {
			return false
		}
		t.StartedAt = tail.Messages[0].Timestamp
	}
	if len(base.Messages) == 0 || len(tail.Messages) == 0 ||
		proof.Linear == nil && (s.ID != t.ID || s.File.Path != t.File.Path || s.Machine != t.Machine || s.Project != t.Project) ||
		t.StartedAt.Before(s.EndedAt) || t.StartedAt.IsZero() || s.EndedAt.IsZero() ||
		s.SessionKind != "" || s.Entrypoint == "sdk-cli" {
		return false
	}
	last := base.Messages[len(base.Messages)-1]
	if proof.Linear == nil && (proof.Parent != last.SourceUUID || last.Role == RoleAssistant && tail.Messages[0].Role == RoleAssistant) {
		return false
	}
	if t.Cwd != "" && t.Cwd != s.Cwd ||
		t.StartCwd != "" && t.StartCwd != s.StartCwd ||
		t.GitBranch != "" && t.GitBranch != s.GitBranch ||
		t.SourceVersion != "" && t.SourceVersion != s.SourceVersion ||
		t.SourceSessionID != "" && t.SourceSessionID != s.SourceSessionID ||
		t.Entrypoint != "" && t.Entrypoint != s.Entrypoint {
		return false
	}
	seen := make(map[string]bool, len(base.Messages)+len(tail.Messages))
	for index, set := range [][]ParsedMessage{base.Messages, tail.Messages} {
		for _, m := range set {
			if seen[m.SourceUUID] && (index != 0 || proof.Linear == nil) {
				return false
			}
			seen[m.SourceUUID] = true
		}
	}
	h := sha256.New()
	if h.(encoding.BinaryUnmarshaler).UnmarshalBinary(proof.HashState) != nil {
		return false
	}
	messages := slices.Concat(base.Messages, tail.Messages)
	for i := len(base.Messages); i < len(messages); i++ {
		messages[i].Ordinal = i
	}
	// The prefix already has a nonempty preview. Its channel-origin
	// metadata is private to the original parse and absent on the wire.
	preview := s.FirstMessage
	if summarizeClaudeMessages(ctx, s, messages, tail.Messages) != nil {
		return false
	}
	s.FirstMessage = preview
	s.TerminationStatus = Classify(messages, claudeStopReason(messages), false)
	s.File.Size += t.File.Size
	s.File.Mtime = t.File.Mtime
	s.File.Hash = hex.EncodeToString(h.Sum(nil))
	s.EndedAt = laterTime(s.EndedAt, t.EndedAt)
	base.Messages = messages
	return true
}

// ClaudeLinearCheckpoint supplies the native incremental scan with the
// identity and streaming boundary previously read from the local database.
type ClaudeLinearCheckpoint struct {
	Name, Entrypoint, Label, Cwd, Branch, Version, ID, MessageID string
	Timestamp                                                    time.Time
}

// Only adjacent assistant entries merge. A tool result separates two
// calls even if the provider reuses the same message ID for both.
func (c *ClaudeLinearCheckpoint) observe(row gjson.Result) bool {
	switch row.Get("type").Str {
	case "assistant":
		c.MessageID = strings.Clone(row.Get("message.id").Str)
	case "user":
		c.MessageID = ""
	default:
		return false
	}
	return true
}

func (claudeAppend) Resume(ctx context.Context, path string, p HostedAppendProof) (ParseResult, *HostedAppendProof) {
	var r ParseResult
	if p.Linear == nil {
		return r, nil
	}
	state := *p.Linear
	c := &state
	priorID := c.MessageID
	p.Linear = c
	scan := openAppendStream(path, &p)
	if scan == nil {
		return r, nil
	}
	defer scan.file.Close()
	first := true
	for scan.Scan() {
		line := scan.Text()
		// The suffix tree contains no saved outputs. Late identity fields
		// and external result references need the complete materialization.
		if ctx.Err() != nil || !gjson.Valid(line) || strings.Contains(line, "persisted-output") || strings.Contains(line, "persistedOutputPath") {
			return r, nil
		}
		row := gjson.Parse(line)
		if row.Get("type").Str == "ai-title" {
			if title := strings.TrimSpace(row.Get("aiTitle").Str); title != "" && title != c.Name {
				return r, nil
			}
		}
		if c.observe(row) && first {
			if c.MessageID != "" && c.MessageID == priorID {
				return r, nil
			}
			first = false
		}
		if row.Get("isSidechain").Bool() || row.Get("type").Str == "attachment" && row.Get("attachment.type").Str == "queued_command" {
			return r, nil
		}
		for key, stored := range map[string]string{"cwd": c.Cwd, "version": c.Version, "gitBranch": c.Branch, "sessionId": c.ID} {
			if v := row.Get(key).Str; v != "" && stored == "" {
				return r, nil
			}
		}
	}
	linear := true
	msgs, links, end, n, err := claudeParseSessionFrom(ctx, path, 0, claudeIncrementalScan{
		limit: scan.info.Size(), startOrdinal: p.Ordinal, stored: claudeStoredIdentity{entrypoint: c.Entrypoint, agentLabel: c.Label},
		storedLinearParse: &linear, storedTailClaudeMessageID: &priorID, storedTailTimestamp: c.Timestamp, storedSessionName: &c.Name,
	})
	// The complete snapshot already includes inline results, even when
	// their calls precede the suffix. Only a late agent mapping can
	// retroactively annotate a stored call.
	for _, link := range links {
		if link.SubagentSessionID != "" {
			return r, nil
		}
	}
	if err != nil || n != scan.info.Size() || len(msgs) == 0 {
		return r, nil
	}
	r.Messages = msgs
	r.Session.EndedAt = end
	p.Ordinal += len(msgs)
	c.Timestamp = msgs[len(msgs)-1].Timestamp
	return r, scan.finish(&p, &r.Session.File)
}
