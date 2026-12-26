package parser

import (
	"context"
	"crypto/sha256"
	"encoding"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func hostedFixture(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "session.jsonl")
	require.NoError(t, os.WriteFile(path, []byte(body), 0600))
	return path
}

func TestHostedResumeRejectsUnverifiedRecords(t *testing.T) {
	const stamp = "2026-01-01T00:00:02Z"
	hashState, err := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
	require.NoError(t, err)
	cursor, err := new(codexCursorState).MarshalBinary()
	require.NoError(t, err)
	pi := `{"type":"message","id":"b","parentId":"a","timestamp":"2026-01-01T00:00:02Z","message":{"role":"user","content":"next"}}`
	for _, tc := range []struct {
		agent  AgentType
		valid  string
		reject []string
	}{
		{AgentCodex, testjsonl.CodexMsgJSON("user", "next", stamp), []string{
			`{"type":"session_meta","payload":{"id":"other"}}`,
			`{"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"total_tokens":12}}}}`,
			`{"type":"response_item","payload":{"type":"function_call","role":"assistant"}}`,
		}},
		{AgentPi, pi, []string{
			strings.Replace(pi, `"parentId":"a"`, `"parentId":"other"`, 1),
			strings.Replace(pi, "user", "toolResult", 1),
			strings.Replace(pi, stamp, "invalid", 1),
			`{"type":"model_change","modelId":"test","parentId":"a","id":"c"}`,
			`{"type":"message","id":"c","parentId":"a","timestamp":"2026-01-01T00:00:03Z","message":{"role":"assistant","content":[{"type":"toolCall","name":"read","id":"call","arguments":{}}]}}`,
		}},
	} {
		t.Run(string(tc.agent), func(t *testing.T) {
			adapter := HostedAppends(tc.agent).(HostedResumer)
			p := HostedAppendProof{HashState: hashState, Cursor: cursor, Parent: "a", Ordinal: 1}
			path := hostedFixture(t, tc.valid+"\n")
			_, proof := adapter.Resume(t.Context(), path, p)
			require.NotNil(t, proof)
			for _, bad := range tc.reject {
				_, proof = adapter.Resume(t.Context(), hostedFixture(t, tc.valid+"\n"+bad+"\n"), p)
				require.Nil(t, proof, bad)
			}
			for _, body := range []string{"", tc.valid, "{broken}\n", strings.Repeat("x", 4<<20) + "\n"} {
				_, proof = adapter.Resume(t.Context(), hostedFixture(t, body), p)
				require.Nil(t, proof)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, proof = adapter.Resume(ctx, path, p)
			require.Nil(t, proof)
			_, proof = adapter.Resume(t.Context(), path+".missing", p)
			require.Nil(t, proof)
			corrupt := p
			corrupt.HashState = []byte("invalid")
			_, proof = adapter.Resume(t.Context(), path, corrupt)
			require.Nil(t, proof)
			if tc.agent == AgentCodex {
				corrupt = p
				corrupt.Cursor = []byte("invalid")
				_, proof = adapter.Resume(t.Context(), path, corrupt)
				require.Nil(t, proof)
			}
		})
	}
}

func TestHostedJoinRejectsInvalidBoundaries(t *testing.T) {
	now := time.Unix(100, 0)
	for _, agent := range []AgentType{AgentClaude, AgentPi, AgentCodex} {
		t.Run(string(agent), func(t *testing.T) {
			adapter := HostedAppends(agent)
			base := ParseResult{Session: ParsedSession{Agent: agent, FirstMessage: "start", MessageCount: 1, EndedAt: now}, Messages: []ParsedMessage{{SourceUUID: "a@1", Timestamp: now, Role: RoleUser}}}
			p := HostedAppendProof{Parent: "a@1", Ordinal: 2, HashState: []byte("invalid")}
			tail := ParseResult{Session: ParsedSession{StartedAt: now, EndedAt: now}, Messages: []ParsedMessage{{SourceUUID: "b@2", SourceParentUUID: "a@1", Ordinal: 1, Timestamp: now}}}
			require.False(t, adapter.Join(t.Context(), &base, ParseResult{}, p))
			tail.Session.StartedAt = now.Add(-time.Second)
			tail.Messages[0].Timestamp = tail.Session.StartedAt
			require.False(t, adapter.Join(t.Context(), &base, tail, p))
			tail.Session.StartedAt = now
			tail.Messages[0].Timestamp = now
			if agent == AgentCodex {
				tail.Messages[0].Ordinal = 3
				require.False(t, adapter.Join(t.Context(), &base, tail, p))
			} else {
				tail.Messages[0].SourceUUID = "a@1"
				require.False(t, adapter.Join(t.Context(), &base, tail, p))
			}
			if agent == AgentClaude {
				tail.Messages[0].SourceUUID = "b@2"
				require.False(t, adapter.Join(t.Context(), &base, tail, p))
				tail.Session.GitBranch = "other"
				require.False(t, adapter.Join(t.Context(), &base, tail, p))
			}
			require.Len(t, base.Messages, 1)
		})
	}
}

func TestHostedClaudeProof(t *testing.T) {
	const line = `{"type":"user","uuid":"a","message":{"content":"hello"}}`
	body := `{"type":"progress"}` + "\n" + line + "\n"
	a := claudeAppend{}
	r := ParseResult{Session: ParsedSession{Agent: AgentClaude, ClaudeLinearParse: new(bool), FirstMessage: "hello", MessageCount: 1, UserMessageCount: 1, File: FileInfo{Hash: fmt.Sprintf("%x", sha256.Sum256([]byte(body)))}}, Messages: []ParsedMessage{{SourceUUID: "a", Timestamp: time.Unix(1, 0)}}}
	path := hostedFixture(t, body)
	p := a.Check(t.Context(), path, r, nil)
	require.NotNil(t, p)
	for _, bad := range []string{
		`{"type":"system"}`, `{"type":"user","uuid":"other"}`,
		strings.Replace(line, `"message"`, `"sessionId":"other","message"`, 1),
		strings.Replace(line, `"message"`, `"unknown":1,"message"`, 1),
		strings.Replace(line, `"hello"`, `null`, 1),
	} {
		require.Nil(t, a.Check(t.Context(), hostedFixture(t, bad+"\n"), r, p))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Nil(t, a.Check(ctx, path, r, nil))
	require.Nil(t, a.Check(t.Context(), path+".missing", r, nil))
	require.Nil(t, a.Check(t.Context(), hostedFixture(t, line), r, nil))
	require.False(t, plainClaudeAppend([]byte("{broken}"), "", r.Messages[0]))
	branch := r
	branch.Messages = append([]ParsedMessage{r.Messages[0]}, ParsedMessage{SourceUUID: "b", Ordinal: 1, SourceParentUUID: "other"})
	branch.Session.MessageCount = 2
	fork := body + `{"type":"user","uuid":"b","parentUuid":"other","message":{"content":"branch"}}` + "\n"
	require.Nil(t, a.Check(t.Context(), hostedFixture(t, fork), branch, nil))
	r.Messages[0].HasToolUse = true
	require.Nil(t, a.Check(t.Context(), hostedFixture(t, line+"\n"), r, p))
	r.Session.File.Hash = ""
	require.Nil(t, a.Check(t.Context(), path, r, nil))
	r.Session.File.Hash = "invalid"
	require.Nil(t, a.Check(t.Context(), path, r, nil))
	r.Session.FirstMessage = ""
	require.Nil(t, a.Check(t.Context(), path, r, nil))
	require.Nil(t, a.Check(t.Context(), path, ParseResult{}, nil))
}

func TestHostedPiModelInheritance(t *testing.T) {
	const header = `{"type":"session","id":"demo","cwd":"/work"}` + "\n"
	const prefix = header + `{"type":"message","id":"a","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"start"}}` + "\n" +
		`{"type":"message","id":"b","parentId":"a","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","model":"test-model","content":[{"type":"text","text":"reply"}]}}` + "\n"
	const suffix = `{"type":"message","id":"c","parentId":"b","timestamp":"2026-01-01T00:00:03Z","message":{"role":"assistant","content":[{"type":"text","text":"continued"}]}}` + "\n"
	a := piAppend{}
	sess, msgs := runPiParserTest(t, prefix)
	sess.File.Hash = fmt.Sprintf("%x", sha256.Sum256([]byte(prefix)))
	base := ParseResult{Session: *sess, Messages: msgs}
	p := a.Check(t.Context(), hostedFixture(t, prefix), base, nil)
	require.NotNil(t, p)
	require.Equal(t, "test-model", p.Model)
	require.Nil(t, a.Check(t.Context(), filepath.Join(t.TempDir(), "missing"), base, nil))
	for _, invalid := range []string{"", header, strings.Replace(prefix, `"type":"session"`, `"type":"session","parentSession":"parent"`, 1), prefix + suffix} {
		require.Nil(t, a.Check(t.Context(), hostedFixture(t, invalid), base, nil))
	}
	tail, next := a.Resume(t.Context(), hostedFixture(t, suffix), *p)
	require.NotNil(t, next)
	require.True(t, a.Join(t.Context(), &base, tail, *next))
	_, expected := runPiParserTest(t, prefix+suffix)
	require.Equal(t, expected, base.Messages)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte(prefix+suffix))), base.Session.File.Hash)
}

func TestHostedRejectsForkedSnapshots(t *testing.T) {
	require.Nil(t, HostedAppends(AgentType("unknown")))
	r := ParseResult{Session: ParsedSession{ParentSessionID: "parent", FirstMessage: "start", EndedAt: time.Unix(100, 0), MessageCount: 1}, Messages: []ParsedMessage{{Role: RoleUser}}}
	for _, agent := range []AgentType{AgentPi, AgentCodex} {
		require.Nil(t, HostedAppends(agent).Check(t.Context(), "", r, nil))
	}
}
