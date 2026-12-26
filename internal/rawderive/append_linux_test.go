//go:build linux && (amd64 || arm64) && !race

package rawderive

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestHostedClaudeAppend(t *testing.T) {
	p, err := NewSubprocessParser(20 * time.Second)
	require.NoError(t, err)
	if err = p.Preflight(t.Context()); err != nil {
		if os.Getenv("RAW_SANDBOX_REQUIRED") == "1" {
			require.NoError(t, err)
		}
		t.Skip("kernel isolation unavailable")
	}
	store := &materializerStore{objects: map[rawsync.ObjectRef][]byte{}}
	mat := Materializer{Store: store, BaseDir: t.TempDir(), MaxTotalBytes: MaxMaterializedBytes}
	var m rawsync.CanonicalManifest
	var got ParsedManifest
	w := Worker{Materializer: mat, Parser: p, Manifests: manifestSourceFunc(func(context.Context, JobLease) (rawsync.CanonicalManifest, error) { return m, nil }), Projection: projectionSinkFunc(func(_ context.Context, _ JobLease, _ rawsync.CanonicalManifest, p ParsedManifest) error {
		got = p
		return nil
	})}
	record := func(i int, parent, role, body string) string {
		return fmt.Sprintf(`{"type":"%s","uuid":"m%d","parentUuid":"%s","sessionId":"session","timestamp":"2026-01-01T00:00:%02dZ","message":{"role":"%s","content":"%s"}}`+"\n", role, i, parent, i, role, body)
	}
	add := func(text string) rawsync.ObjectRef {
		b := []byte(text)
		ref := objectRefForBytes(t, b)
		store.objects[ref] = b
		return ref
	}
	prefix := record(0, "", "user", "hello")
	for i := 1; i <= 10; i++ {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		prefix += record(i, fmt.Sprintf("m%d", i-1), role, "turn")
	}
	a := add(prefix)
	b := add(record(11, "m10", "assistant", strings.Repeat("r", 60_265-len(record(11, "m10", "assistant", "")))))
	sidecar := add("retained output")
	companions := 1
	if os.Getenv("AGENTSVIEW_TEST_LARGE_APPEND") == "1" {
		companions = 146
		sidecar = add(strings.Repeat("x", 2600000))
	}
	c := add(strings.Replace(record(12, "m11", "user", "question"), `"type":"user"`, `"type":"user","promptSource":"user"`, 1))
	fork := add(record(13, "m0", "user", "branch"))
	run := func(refs []rawsync.ObjectRef, hit bool) {
		t.Helper()
		e := rawsync.Entry{Path: "project/session.jsonl", Type: "file", Objects: refs}
		for _, ref := range refs {
			e.Length += ref.Length
		}
		entries := []rawsync.Entry{e}
		for j := range companions {
			entries = append(entries, rawsync.Entry{Path: fmt.Sprintf("project/session/tool-results/%03d.txt", j), Type: "file", Length: sidecar.Length, Objects: []rawsync.ObjectRef{sidecar}})
		}
		m = parserTestManifest(t, parser.AgentClaude, "/canonical/project/session.jsonl", entries)
		start := time.Now()
		store.opened = nil
		stage, err := w.runPipeline(t.Context(), JobLease{Identity: m.Identity, ManifestID: m.ManifestID, ProcessingVersion: "v1"})
		require.NoError(t, err, stage)
		if hit {
			require.Equal(t, refs[len(refs)-1:], store.opened)
		} else {
			require.GreaterOrEqual(t, len(store.opened), len(refs)+companions)
		}
		duration := time.Since(start)
		start = time.Now()
		full, _, err := w.parseFull(t.Context(), m, false)
		require.NoError(t, err)
		if hit {
			t.Logf("append %d bytes, full %d bytes, worker %v, full parse %v", refs[len(refs)-1].Length, e.Length+int64(companions)*sidecar.Length, duration, time.Since(start))
		}
		full.proof = nil
		require.Equal(t, full, got)
	}
	run([]rawsync.ObjectRef{a}, false)
	require.NotNil(t, w.appends.load())
	run([]rawsync.ObjectRef{a, b}, true)
	run([]rawsync.ObjectRef{a, b, c}, true)
	run([]rawsync.ObjectRef{a, b, c, fork}, false)
	require.Len(t, got.Outcome.Results, 2)
	run([]rawsync.ObjectRef{add(strings.Replace(prefix, "hello", "other", 1)), b}, false)
	channel := add(strings.Replace(strings.Replace(prefix, "hello", `<channel source=\"telegram\">question</channel>`, 1), `"type":"user"`, `"type":"user","isMeta":true,"origin":{"kind":"channel"}`, 1))
	run([]rawsync.ObjectRef{channel}, false)
	saved := &savedProjection{projectionSinkFunc: w.Projection.(projectionSinkFunc), data: w.appends.load().marshal()}
	w.Projection = saved
	// Another worker has published the required prefix while this worker
	// still has a different source in memory.
	stale := *w.appends.load()
	stale.manifest.Manifest.SourceKey = "/other/project/session.jsonl"
	w.appends.last = &stale
	run([]rawsync.ObjectRef{channel, b}, true)
	require.Equal(t, 1, saved.loads)
	require.Equal(t, "question", got.Outcome.Results[0].Result.Session.FirstMessage)
	w.appends.last = nil
	saved.err = fmt.Errorf("checkpoint unavailable")
	run([]rawsync.ObjectRef{channel, b, c}, false)
	require.Equal(t, 2, saved.loads)
	w.Projection = saved.projectionSinkFunc
	linear := add(strings.Replace(prefix, `"parentUuid":"m0"`, `"parentUuid":"hidden"`, 1))
	tools := add(`{"type":"api-request"}
{"type":"assistant","uuid":"call","parentUuid":"m10","sessionId":"session","timestamp":"2026-01-01T00:00:11Z","message":{"id":"reply","role":"assistant","content":[{"type":"tool_use","id":"tool","name":"Read","input":{}}]}}
{"type":"user","uuid":"result","parentUuid":"call","sessionId":"session","timestamp":"2026-01-01T00:00:12Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool","content":"result"}]}}
`)
	run([]rawsync.ObjectRef{linear}, false)
	run([]rawsync.ObjectRef{linear, tools}, true)
	pieces := strings.SplitN(string(store.objects[tools]), `{"type":"user"`, 2)
	call, result := add(pieces[0]), add(`{"type":"user"`+pieces[1])
	run([]rawsync.ObjectRef{linear}, false)
	run([]rawsync.ObjectRef{linear, call}, true)
	run([]rawsync.ObjectRef{linear, call, result}, true)
	run([]rawsync.ObjectRef{linear, tools}, false)
	reply := add(strings.Replace(record(13, "result", "assistant", "done"), `"message":{`, `"message":{"id":"reply",`, 1))
	run([]rawsync.ObjectRef{linear, tools, reply}, true)
	continuation := add(strings.Replace(record(14, "m13", "assistant", "done now"), `"message":{`, `"message":{"id":"reply",`, 1))
	run([]rawsync.ObjectRef{linear, tools, reply, continuation}, false)
	named := add(`{"type":"ai-title","aiTitle":"Early"}` + "\n" + strings.ReplaceAll(strings.Replace(prefix, `"parentUuid":"m0"`, `"parentUuid":"hidden"`, 1), `"sessionId"`, `"cwd":"/start","gitBranch":"main","version":"1","sessionId"`))
	run([]rawsync.ObjectRef{named}, false)
	moved := add(strings.Replace(record(11, "m10", "user", "moved"), `"sessionId"`, `"cwd":"/other","gitBranch":"topic","version":"2","sessionId"`, 1))
	run([]rawsync.ObjectRef{named, moved}, true)
	title := add(`{"type":"ai-title","aiTitle":"Late"}` + "\n" + record(12, "m11", "assistant", "done"))
	run([]rawsync.ObjectRef{named, moved, title}, false)
	require.Equal(t, "Late", got.Outcome.Results[0].Result.Session.SessionName)

}

type borrowingProjection struct{ projectionSinkFunc }

func (borrowingProjection) BorrowsParsedManifest() {}

func TestHostedNativeAppend(t *testing.T) {
	p, err := NewSubprocessParser(20 * time.Second)
	require.NoError(t, err)
	if err = p.Preflight(t.Context()); err != nil {
		if os.Getenv("RAW_SANDBOX_REQUIRED") == "1" {
			require.NoError(t, err)
		}
		t.Skip("kernel isolation unavailable")
	}
	for _, agent := range []parser.AgentType{parser.AgentPi, parser.AgentOMP, parser.AgentOMO, parser.AgentStepCode, parser.AgentPrimeAgent, parser.AgentCodex} {
		t.Run(string(agent), func(t *testing.T) {
			root := t.TempDir()
			const id = "11111111-2222-4333-8444-555555555555"
			if agent == parser.AgentCodex {
				index := filepath.Join(root, parser.CodexSessionIndexFilename)
				require.NoError(t, os.WriteFile(index, []byte(`{"id":"`+id+`","thread_name":"Indexed"}`+"\n"), 0600))
				root = filepath.Join(root, "sessions")
				require.NoError(t, os.Mkdir(root, 0700))
			}
			path := filepath.Join(root, "rollout-2026-09-09T10-00-00-"+id+".jsonl")
			if agent == parser.AgentOMP {
				path = filepath.Join(root, "project", "demo.jsonl")
				require.NoError(t, os.Mkdir(filepath.Dir(path), 0700))
			}
			stamp := func(i int) string { return fmt.Sprintf("2026-09-09T10:00:%02dZ", i) }
			header := testjsonl.CodexSessionMetaJSON(id, "/work/project", "codex_cli_rs", stamp(0))
			record := func(i int, role string) string {
				if agent == parser.AgentCodex {
					return testjsonl.CodexMsgJSON(role, fmt.Sprint("turn ", i), stamp(i)) + "\n"
				}
				parent := fmt.Sprintf("m%d", i-1)
				if i == 1 {
					parent = ""
				}
				return fmt.Sprintf(`{"type":"message","id":"m%d","parentId":"%s","timestamp":"%s","message":{"role":"%s","model":"test","content":[{"type":"text","text":"turn %d"}]}}`+"\n", i, parent, stamp(i), role, i)
			}
			fallback := `{"type":"event_msg","payload":{"type":"thread_rolled_back"},"timestamp":"2026-09-09T10:00:04Z"}` + "\n"
			if parser.IsPiRawCaptureAgent(agent) {
				header = `{"type":"session","id":"demo","cwd":"/work/project"}`
				fallback = strings.Replace(record(4, "assistant"), "m3", "m1", 1)
			}
			require.NoError(t, os.WriteFile(path, []byte(header+"\n"+record(1, "user")), 0600))
			provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{root}})
			require.True(t, ok)
			sources, err := provider.SourcesForChangedPath(t.Context(), parser.ChangedPathRequest{Path: path})
			require.NoError(t, err)
			require.Len(t, sources, 1)
			m, objects := manifestFromCapturePlan(t, agent, provider, sources[0])
			if agent == parser.AgentCodex {
				require.Len(t, m.Manifest.Entries, 2)
			}
			store := &materializerStore{objects: objects}
			var got ParsedManifest
			w := Worker{Materializer: Materializer{Store: store, BaseDir: t.TempDir(), MaxTotalBytes: MaxMaterializedBytes}, Parser: p, Manifests: manifestSourceFunc(func(context.Context, JobLease) (rawsync.CanonicalManifest, error) { return m, nil }), Projection: projectionSinkFunc(func(_ context.Context, _ JobLease, _ rawsync.CanonicalManifest, p ParsedManifest) error {
				got = p
				return nil
			})}
			w.Projection = borrowingProjection{w.Projection.(projectionSinkFunc)}
			tools := testjsonl.CodexFunctionCallWithCallIDJSON("read", "call", map[string]string{}, stamp(4)) + "\n"
			result := testjsonl.CodexFunctionCallOutputJSON("call", "result", stamp(5)) + "\n"
			after := testjsonl.CodexTokenCountJSON(stamp(6), 100, 10, 5) + "\n" + record(7, "assistant") + testjsonl.CodexTokenCountJSON(stamp(8), 120, 15, 5) + "\n" + `{"type":"event_msg","payload":{"type":"task_complete"},"timestamp":"2026-09-09T10:00:09Z"}` + "\n"
			if parser.IsPiRawCaptureAgent(agent) {
				tools = `{"type":"custom","id":"meta","parentId":"m3"}
{"type":"message","id":"m4","parentId":"meta","timestamp":"2026-09-09T10:00:04Z","message":{"role":"assistant","content":[{"type":"toolCall","name":"read","id":"call","arguments":{}}]}}
`
				result = `{"type":"message","id":"m5","parentId":"m4","timestamp":"2026-09-09T10:00:05Z","message":{"role":"toolResult","toolCallId":"call","content":[{"type":"text","text":"result"}]}}
`
				after = record(6, "assistant")
			}
			for i, suffix := range []string{"", record(2, "assistant"), record(3, "user"), tools, result, after, fallback, record(9, "user")} {
				var ref rawsync.ObjectRef
				if i > 0 {
					if i != 7 && i != 2 && i != 4 {
						cp := w.appends.load()
						require.NotNil(t, cp)
						w.appends.last = restoreCheckpoint(cp.marshal(), m.Identity)
						w.appends.warm = nil
						require.NotNil(t, w.appends.last)
					}
					ref = objectRefForBytes(t, []byte(suffix))
					store.objects[ref] = []byte(suffix)
					next := m.Manifest
					next.Entries = append([]rawsync.Entry(nil), next.Entries...)
					e := &next.Entries[primaryAppendEntry(m)]
					e.Length += ref.Length
					e.ModTimeNS++
					e.Objects = append(e.Objects, ref)
					m, err = rawsync.ValidateAndCanonicalize(m.Identity, next, rawsync.DefaultManifestLimits())
					require.NoError(t, err)
				}
				store.opened = nil
				stage, err := w.runPipeline(t.Context(), JobLease{Identity: m.Identity, ManifestID: m.ManifestID, ProcessingVersion: "v1"})
				require.NoError(t, err, stage)
				if i >= 1 && i <= 5 || i == 7 && agent == parser.AgentCodex {
					require.Equal(t, []rawsync.ObjectRef{ref}, store.opened)
				} else {
					require.GreaterOrEqual(t, len(store.opened), i+1)
				}
				full, _, err := w.parseFull(t.Context(), m, false)
				require.NoError(t, err)
				full.proof = nil
				require.Equal(t, full, got)
			}
		})
	}
}

type savedProjection struct {
	projectionSinkFunc
	data  []byte
	loads int
	err   error
}

func (s *savedProjection) LoadAppendCheckpoint(context.Context, rawsync.CanonicalManifest) ([]byte, error) {
	s.loads++
	return s.data, s.err
}
func (s *savedProjection) ProjectWithCheckpoint(ctx context.Context, l JobLease, m rawsync.CanonicalManifest, p ParsedManifest, data []byte) error {
	s.data = data
	return s.Project(ctx, l, m, p)
}
