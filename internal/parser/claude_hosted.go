package parser

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/tidwall/gjson"
)

// ClaudeAppendProof is produced inside the parser sandbox. A suffix must
// continue a single chain, with no records that edit earlier messages.
type ClaudeAppendProof struct {
	HashState []byte
	Parent    string
}

// CheckClaudeAppend verifies a one-to-one mapping between records and
// messages. A missing proof only disables reuse of this generation.
func CheckClaudeAppend(ctx context.Context, path string, r ParseResult, prior []byte) *ClaudeAppendProof {
	s := r.Session
	if s.Agent != AgentClaude || s.IsTruncated || s.MalformedLines != 0 || len(r.Messages) == 0 || s.MessageCount != len(r.Messages) || s.ParentSessionID != "" || s.RelationshipType != "" || s.ClaudeLinearParse == nil || len(s.ClaudeSubagentSources) != 0 {
		return nil
	}
	if len(prior) == 0 && (*s.ClaudeLinearParse || s.FirstMessage == "" || s.UserMessageCount == 0) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	h := sha256.New()
	if len(prior) > 0 && h.(encoding.BinaryUnmarshaler).UnmarshalBinary(prior) != nil {
		return nil
	}
	// Keep proof generation optional even for records larger than the
	// append scanner's budget. The full parser has its own line limit.
	scanner := bufio.NewScanner(io.TeeReader(f, h))
	scanner.Buffer(nil, 4<<20)
	scanner.Split(func(data []byte, eof bool) (int, []byte, error) {
		advance, token, err := bufio.ScanLines(data, eof)
		if eof && advance > 0 && data[advance-1] != '\n' {
			return 0, nil, io.ErrUnexpectedEOF
		}
		return advance, token, err
	})
	proof := new(ClaudeAppendProof)
	i := 0
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		line := scanner.Bytes()
		kind := gjson.GetBytes(line, "type").Str
		if len(prior) == 0 {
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
		if len(prior) > 0 && !plainClaudeAppend(line, s.ID, msg) {
			return nil
		}
		i++
	}
	if scanner.Err() != nil || i != len(r.Messages) {
		return nil
	}
	if len(prior) == 0 && (proof.Parent != "" || hex.EncodeToString(h.Sum(nil)) != s.File.Hash) {
		return nil
	}
	proof.HashState, err = h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return nil
	}
	return proof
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
		case "type", "uuid", "parentUuid", "timestamp", "sessionId", "message", "requestId", "isSidechain", "cwd", "version", "gitBranch", "entrypoint", "userType", "promptId", "permissionMode":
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

// JoinClaudeAppend builds the same complete snapshot the hosted publisher
// accepts. Never mutate the prefix until all cross-boundary checks pass.
func JoinClaudeAppend(ctx context.Context, base *ParseResult, tail ParseResult, proof ClaudeAppendProof) bool {
	s, t := &base.Session, tail.Session
	if len(base.Messages) == 0 || len(tail.Messages) == 0 ||
		s.ID != t.ID || s.File.Path != t.File.Path || s.Machine != t.Machine || s.Project != t.Project ||
		t.StartedAt.Before(s.EndedAt) || t.StartedAt.IsZero() || s.EndedAt.IsZero() ||
		s.SessionKind != "" || s.Entrypoint == "sdk-cli" {
		return false
	}
	last := base.Messages[len(base.Messages)-1]
	if proof.Parent != last.SourceUUID || last.Role == RoleAssistant && tail.Messages[0].Role == RoleAssistant {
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
	for _, set := range [][]ParsedMessage{base.Messages, tail.Messages} {
		for _, m := range set {
			if seen[m.SourceUUID] {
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
	first, users, err := firstMessageAndUserCountContext(ctx, messages)
	if err != nil {
		return false
	}
	if err = accumulateMessageTokenUsageContext(ctx, s, tail.Messages); err != nil {
		return false
	}
	s.FirstMessage, s.UserMessageCount, s.MessageCount = first, users, len(messages)
	s.LaunchedRuns = launchedRuns(messages)
	s.TerminationStatus = Classify(messages, claudeStopReason(messages), false)
	s.File.Size += t.File.Size
	s.File.Mtime = t.File.Mtime
	s.File.Hash = hex.EncodeToString(h.Sum(nil))
	s.EndedAt = t.EndedAt
	base.Messages = messages
	return true
}
