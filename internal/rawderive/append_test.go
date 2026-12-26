package rawderive

import (
	"bytes"
	"crypto/sha256"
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

func TestHostedCodexIndexAndOversizedPrefix(t *testing.T) {
	t.Parallel()
	old, extra := objectRefForBytes(t, []byte("old")), objectRefForBytes(t, []byte("more"))
	manifest := func(appendRow bool) rawsync.CanonicalManifest {
		e := rawsync.Entry{Path: "sessions/rollout.jsonl", Type: "file", Length: 3, Objects: []rawsync.ObjectRef{old}, ModTimeNS: 10}
		if appendRow {
			e.Length += 4
			e.Objects = append(e.Objects, extra)
		}
		return parserTestManifest(t, parser.AgentCodex, "codex:demo", []rawsync.Entry{
			{Path: parser.CodexSessionIndexFilename, Type: "file", Length: 3, Objects: []rawsync.ObjectRef{old}, ModTimeNS: 20}, e,
		})
	}
	cp := &appendCheckpoint{manifest: manifest(false), version: "v1"}
	require.Nil(t, cp.marshal())
	w := Worker{Parser: &SubprocessParser{}, Materializer: Materializer{MaxTotalBytes: 100}}
	w.appends.last = cp
	m := manifest(true)
	_, status, err := w.tryAppend(t.Context(), m, "v1")
	require.NoError(t, err)
	require.Equal(t, appendOversized, status)
	i := primaryAppendEntry(m)
	require.GreaterOrEqual(t, i, 0)
	m.Manifest.Entries[1-i].ModTimeNS++
	_, ok := cp.suffix(m, "v1", 100)
	require.False(t, ok)
	m = manifest(true)
	m.Manifest.Entries[i].ModTimeNS--
	_, ok = cp.suffix(m, "v1", 100)
	require.False(t, ok)
}

func TestHostedCacheSeparatesSourcesAndRejectsLegacyProof(t *testing.T) {
	t.Parallel()
	var cache appendCache
	makeEntry := func(name string) *appendCheckpoint {
		ref := objectRefForBytes(t, []byte("abc"))
		m := parserTestManifest(t, parser.AgentPi, "/root/"+name, []rawsync.Entry{{Path: name, Type: "file", Length: 3, Objects: []rawsync.ObjectRef{ref}}})
		cp := &appendCheckpoint{manifest: m, version: "v1", proof: parser.HostedAppendProof{HashState: []byte("abc")}, data: []byte("compressed")}
		cache.publish(m, cp, nil)
		return cp
	}
	a, b := makeEntry("a.jsonl"), makeEntry("b.jsonl")
	require.Same(t, a, cache.lookup(a.manifest))
	require.Same(t, b, cache.lookup(b.manifest))
	wire := a.marshal()
	require.NotNil(t, restoreCheckpoint(wire, a.manifest.Identity))
	legacy := bytes.Replace(wire, []byte(`"Format":3`), []byte(`"Format":1`), 1)
	sum := sha256.Sum256(legacy[32:])
	copy(legacy, sum[:])
	require.Nil(t, restoreCheckpoint(legacy, a.manifest.Identity))
	cache.publish(a.manifest, nil, nil)
	require.Nil(t, cache.lookup(a.manifest))
	require.Same(t, b, cache.lookup(b.manifest))
}

func TestCheckpointFrameLimits(t *testing.T) {
	frame := []byte{0, 0, 0, 1, 0, 0, 0, 1, 0}
	n, size, ok := checkpointSize(bytes.Repeat(frame, checkpointFrames))
	require.True(t, ok)
	require.Equal(t, checkpointFrames, n)
	require.Equal(t, checkpointFrames, size)
	for _, invalid := range [][]byte{frame[:7], frame[:8], bytes.Repeat(frame, checkpointFrames+1), append(bytes.Clone(frame), 0, 0, 0, 1, 4, 0, 0, 0, 0)} {
		_, _, ok := checkpointSize(invalid)
		require.False(t, ok)
	}
}

func TestWarmCheckpointExclusiveOwnership(t *testing.T) {
	var cache appendCache
	cp := &appendCheckpoint{}
	base := &ParsedManifest{}
	cache.publish(cp.manifest, cp, base)
	require.Nil(t, cache.take(&appendCheckpoint{}))
	require.Same(t, base, cache.take(cp))
	require.Nil(t, cache.take(cp))
}
