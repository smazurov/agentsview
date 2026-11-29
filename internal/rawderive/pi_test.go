package rawderive

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
)

const (
	piParityUser      = `{"type":"message","id":"m1","timestamp":"2026-10-09T10:05:01Z","message":{"role":"user","content":"Inspect the source."}}` + "\n"
	piParityAssistant = `{"type":"message","id":"m2","timestamp":"2026-10-09T10:05:02Z","message":{"role":"assistant","content":"Looks ready.","model":"claude-opus-4-5","usage":{"input_tokens":10,"output_tokens":5}}}` + "\n"
	piParityFollowUp  = `{"type":"message","id":"m3","timestamp":"2026-10-09T10:05:03Z","message":{"role":"user","content":"Ship it."}}` + "\n"
)

func appendFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteString(content)
	require.NoError(t, errors.Join(err, f.Close()))
}

func piParityHeader(t *testing.T, id, parentPath string) string {
	t.Helper()
	header := map[string]any{
		"type": "session", "version": 3, "id": id,
		"timestamp": "2026-10-09T10:05:00Z", "cwd": "/work/project",
	}
	if parentPath != "" {
		header["parentSession"] = parentPath
	}
	line, err := json.Marshal(header)
	require.NoError(t, err)
	return string(line) + "\n"
}

// TestPiDurableCaptureHostedParity checks that hosted derivation of captured
// Pi transcripts matches a local parse, including the parent links that a
// /fork and a pi-subagents run resolve by reading their parent transcript,
// and that a growing transcript is captured as an append.
func TestPiDurableCaptureHostedParity(t *testing.T) {
	root := t.TempDir()
	proj := filepath.Join(root, "encoded-cwd")
	parentStem := "2026-10-09T10-00-00-000Z_parent-uuid"
	parentPath := filepath.Join(proj, parentStem+".jsonl")
	forkPath := filepath.Join(proj, "2026-10-09T10-05-00-000Z_fork-uuid.jsonl")
	childPath := filepath.Join(proj, parentStem, "run-abc", "run-0", "session.jsonl")
	// Children record the parent's path on the capturing host, which a hosted
	// worker cannot read; lineage must come from the captured transcripts.
	recordedParent := "/capturing-host/sessions/encoded-cwd/" + parentStem + ".jsonl"
	musePersonalParityWrite(t, parentPath, piParityHeader(t, "parent-uuid", "")+piParityUser+piParityAssistant)
	musePersonalParityWrite(t, forkPath, piParityHeader(t, "fork-uuid", recordedParent)+piParityUser)
	musePersonalParityWrite(t, childPath, piParityHeader(t, "child-uuid", recordedParent)+piParityUser+piParityAssistant)

	p, ok := parser.NewProvider(parser.AgentPi,
		parser.ProviderConfig{Roots: []string{root}, Machine: "hosted-worker"})
	require.True(t, ok)
	discovered, err := p.Discover(t.Context())
	require.NoError(t, err)
	sources := make(map[string]parser.SourceRef, len(discovered))
	for _, source := range discovered {
		sources[source.DisplayPath] = source
	}
	require.Len(t, sources, 3)
	spool := t.TempDir()
	store, err := rawcheckpoint.OpenWithOptions(t.Context(), filepath.Join(spool, "checkpoint.db"),
		rawcheckpoint.Options{SpoolDir: filepath.Join(spool, "objects"), MaxOutboxBytes: 16 << 20})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	require.NoError(t, store.SetDevice(t.Context(), "device-a"))

	objects := map[rawsync.ObjectRef][]byte{}
	// Generations number each source head separately.
	generations := map[string]int64{}
	captureAndCompare := func(path string, wantEntries int, wantParent string, wantRelationship parser.RelationshipType) rawsync.CanonicalManifest {
		t.Helper()
		source := sources[path]
		fingerprint, err := p.Fingerprint(t.Context(), source)
		require.NoError(t, err)
		local, err := p.Parse(t.Context(), parser.ParseRequest{
			Source: source, Fingerprint: fingerprint, Machine: "hosted-worker",
		})
		require.NoError(t, err)
		require.Len(t, local.Results, 1)
		result, err := rawcapture.New(store).Capture(t.Context(), p, source)
		require.NoError(t, err)
		require.Equal(t, rawcapture.StatusCaptured, result.Status)
		manifest, hosted := musePersonalParityHosted(t, store, objects)
		assert.Equal(t, source.Key, manifest.Manifest.SourceKey)
		require.Len(t, manifest.Manifest.Entries, wantEntries)
		require.Len(t, hosted.Outcome.Results, 1)
		l, h := local.Results[0].Result, hosted.Outcome.Results[0].Result
		assert.Equal(t, wantParent, h.Session.ParentSessionID)
		assert.Equal(t, wantRelationship, h.Session.RelationshipType)
		assert.Equal(t, l.Messages, h.Messages)
		// Hosted file identity names the manifest, and a materialized copy
		// has no host inode; everything parsed from the transcript matches.
		l.Session.File = h.Session.File
		assert.Equal(t, l.Session, h.Session)
		generations[source.Key]++
		musePersonalParityAck(t, store, manifest, generations[source.Key])
		return manifest
	}

	captureAndCompare(parentPath, 1, "", parser.RelNone)
	fork := captureAndCompare(forkPath, 2, "pi:parent-uuid", parser.RelFork)
	captureAndCompare(childPath, 2, "pi:parent-uuid", parser.RelSubagent)

	// A growing fork uploads only its new tail on top of the prior objects.
	appendFile(t, forkPath, piParityFollowUp)
	grown := captureAndCompare(forkPath, 2, "pi:parent-uuid", parser.RelFork)
	assert.Equal(t, fork.ManifestID, grown.Manifest.ExpectedParentReceipt)
	forkEntry := func(m rawsync.CanonicalManifest) rawsync.Entry {
		for _, entry := range m.Manifest.Entries {
			if filepath.Base(entry.Path) == filepath.Base(forkPath) {
				return entry
			}
		}
		require.FailNow(t, "no fork entry")
		return rawsync.Entry{}
	}
	before, after := forkEntry(fork), forkEntry(grown)
	require.Len(t, after.Objects, len(before.Objects)+1)
	assert.Equal(t, before.Objects, after.Objects[:len(before.Objects)])
}
