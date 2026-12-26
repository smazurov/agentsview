package rawderive

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestClaudeAppendRequiresSameInputs(t *testing.T) {
	t.Parallel()
	prefix := objectRefForBytes(t, []byte("first"))
	suffix := objectRefForBytes(t, []byte("more"))
	other := objectRefForBytes(t, []byte("other"))
	source := func() rawsync.CanonicalManifest {
		return parserTestManifest(t, parser.AgentClaude, "/root/project/chat.jsonl", []rawsync.Entry{
			{Path: "project/chat.jsonl", Type: "file", Length: 9, Objects: []rawsync.ObjectRef{prefix, suffix}},
			{Path: "project/chat/tool-results/a.txt", Type: "file", Length: 5, Objects: []rawsync.ObjectRef{prefix}},
		})
	}
	m := source()
	m.Manifest.Entries[0].Length = 5
	m.Manifest.Entries[0].Objects = []rawsync.ObjectRef{prefix}
	checkpoint := &appendCheckpoint{manifest: m, version: "original"}
	for _, tc := range []struct {
		name string
		edit func(*rawsync.CanonicalManifest)
	}{
		{"tenant", func(m *rawsync.CanonicalManifest) { m.Identity.TenantID = "other" }},
		{"device", func(m *rawsync.CanonicalManifest) { m.Identity.DeviceID = "other" }},
		{"root", func(m *rawsync.CanonicalManifest) { m.Manifest.ConfiguredRootID = "other" }},
		{"path", func(m *rawsync.CanonicalManifest) { m.Manifest.SourceKey = "/other/project/chat.jsonl" }},
		{"rewritten prefix", func(m *rawsync.CanonicalManifest) { m.Manifest.Entries[0].Objects[0] = other }},
		{"changed sidecar", func(m *rawsync.CanonicalManifest) { m.Manifest.Entries[1].Objects[0] = other }},
		{"removed sidecar", func(m *rawsync.CanonicalManifest) { m.Manifest.Entries = m.Manifest.Entries[:1] }},
		{"sibling transcript", func(m *rawsync.CanonicalManifest) { m.Manifest.Entries[1].Path = "project/fork.jsonl" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := source()
			tc.edit(&next)
			_, ok := checkpoint.suffix(next, "original", 14)
			require.False(t, ok)
		})
	}
	_, ok := checkpoint.suffix(source(), "upgrade", 14)
	require.False(t, ok)
	_, ok = checkpoint.suffix(source(), "original", 13)
	require.False(t, ok)
	tail, ok := checkpoint.suffix(source(), "original", 14)
	require.True(t, ok)
	require.Equal(t, []rawsync.ObjectRef{suffix}, tail.Objects)
}
