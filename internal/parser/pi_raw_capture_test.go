package parser

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPiRawCaptureIsPiOnly checks that only native Pi opts into raw capture.
// The other agents that share Pi's format and provider keep the plain
// provider, so raw discovery and archive import treat them as before.
func TestPiRawCaptureIsPiOnly(t *testing.T) {
	for _, agent := range []AgentType{
		AgentPi, AgentOMO, AgentStepCode, AgentDirectAPI, AgentPrimeAgent, AgentOMP,
	} {
		t.Run(string(agent), func(t *testing.T) {
			provider, ok := NewProvider(agent, ProviderConfig{Roots: []string{t.TempDir()}})
			require.True(t, ok)
			_, planner := provider.(RawCaptureProvider)
			_, streaming := provider.(StreamingRawCaptureSourceProvider)
			caps := provider.Capabilities().RawCapture
			if agent == AgentPi {
				assert.Equal(t, RawCaptureCapabilities{
					Support: CapabilitySupported,
					Shape:   RawCaptureShapeFiles,
					Append:  RawCaptureAppendMany,
				}, caps)
				assert.True(t, planner)
				assert.True(t, streaming)
				return
			}
			assert.Equal(t, CapabilityUnsupported, caps.Support)
			assert.False(t, planner)
			assert.False(t, streaming)
		})
	}
}

// TestPiPlanRawCaptureCarriesParsedLineageInputs checks that a Pi capture
// plan names the transcript and exactly the parent transcripts its parse
// opens for lineage, found relative to the child. Hosted derivation
// recomputes the plan inside a materialized copy, so a parent reachable only
// through a recorded absolute path stays out of the plan.
func TestPiPlanRawCaptureCarriesParsedLineageInputs(t *testing.T) {
	const (
		project    = "encoded-cwd"
		parentStem = "2026-10-09T10-00-00-000Z_parent-uuid"
	)
	parentRel := project + "/" + parentStem + ".jsonl"
	forkRel := project + "/2026-10-09T10-05-00-000Z_fork-uuid.jsonl"
	runRel := project + "/" + parentStem + "/run-abc/run-0/session.jsonl"
	nestedRel := project + "/" + parentStem + "/run-abc/run-0/session/run-def/run-0/session.jsonl"
	headerWith := func(t *testing.T, id, field, value string) string {
		valueJSON, err := json.Marshal(value)
		require.NoError(t, err)
		return `{"type":"session","version":3,"id":"` + id +
			`","timestamp":"2026-10-09T10:05:00Z","cwd":"/work/project","` + field + `":` +
			string(valueJSON) + "}\n"
	}
	tests := []struct {
		name  string
		files func(t *testing.T, root string) map[string]string
		child string
		want  []string
	}{
		{
			name:  "session without a parent",
			child: parentRel,
			want:  []string{parentRel},
		},
		{
			name: "fork beside its parent",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{forkRel: piChildFixture(t, "fork-uuid", filepath.Join(root, parentRel))}
			},
			child: forkRel,
			want:  []string{forkRel, parentRel},
		},
		{
			name: "fork of a parent in another project",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{"other-cwd/fork.jsonl": piChildFixture(t, "fork-uuid", filepath.Join(root, parentRel))}
			},
			child: "other-cwd/fork.jsonl",
			want:  []string{"other-cwd/fork.jsonl"},
		},
		{
			name: "fork whose parent is gone",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{forkRel: piChildFixture(t, "fork-uuid", filepath.Join(root, project, "missing.jsonl"))}
			},
			child: forkRel,
			want:  []string{forkRel},
		},
		{
			name: "branched session",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{forkRel: headerWith(t, "branch-uuid", "branchedFrom", filepath.Join(root, parentRel))}
			},
			child: forkRel,
			want:  []string{forkRel},
		},
		{
			name: "subagent run without a recorded parent",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{runRel: piProviderFixture("child-uuid")}
			},
			child: runRel,
			want:  []string{runRel, parentRel},
		},
		{
			name: "subagent run recording its parent",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{runRel: piChildFixture(t, "child-uuid", filepath.Join(root, parentRel))}
			},
			child: runRel,
			want:  []string{runRel, parentRel},
		},
		{
			name: "subagent run delegated by a subagent",
			files: func(t *testing.T, root string) map[string]string {
				return map[string]string{
					runRel:    piChildFixture(t, "child-uuid", filepath.Join(root, parentRel)),
					nestedRel: piChildFixture(t, "grandchild-uuid", filepath.Join(root, runRel)),
				}
			},
			child: nestedRel,
			want:  []string{nestedRel, runRel},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writeSourceFile(t, filepath.Join(root, parentRel), piProviderFixture("parent-uuid"))
			if tt.files != nil {
				for rel, content := range tt.files(t, root) {
					writeSourceFile(t, filepath.Join(root, filepath.FromSlash(rel)), content)
				}
			}
			provider, ok := NewProvider(AgentPi, ProviderConfig{Roots: []string{root}})
			require.True(t, ok)
			sources, err := provider.Discover(t.Context())
			require.NoError(t, err)
			var source SourceRef
			for _, candidate := range sources {
				if candidate.DisplayPath == filepath.Join(root, filepath.FromSlash(tt.child)) {
					source = candidate
				}
			}
			require.NotEmpty(t, source.Key, "child transcript not discovered")

			plan, supported, err := ResolveRawCapturePlan(t.Context(), provider, source)
			require.NoError(t, err)
			require.True(t, supported)
			got := make([]string, 0, len(plan.Entries))
			for _, entry := range plan.Entries {
				got = append(got, entry.Path)
				assert.True(t, entry.Appendable, "%s should capture appends", entry.Path)
			}
			assert.ElementsMatch(t, tt.want, got)
			assert.Equal(t, source.Key, plan.SourceKey)
		})
	}
}

// TestPiParentSessionUsesSubagentRunWhenRecordedPathIsUnreadable checks that a
// pi-subagents child keeps its parent's identity when the absolute parent path
// in its header names another host, as it does in a hosted copy of captured
// files. The run directory names the parent only when it is the transcript
// the header recorded. Toggle-provable: without the run-directory candidate
// the first case falls back to the recorded file stem.
func TestPiParentSessionUsesSubagentRunWhenRecordedPathIsUnreadable(t *testing.T) {
	const parentStem = "2026-10-09T10-00-00-000Z_parent-uuid"
	root := t.TempDir()
	proj := filepath.Join(root, "encoded-cwd")
	writeSourceFile(t, filepath.Join(proj, parentStem+".jsonl"), piProviderFixture("parent-uuid"))
	childPath := filepath.Join(proj, parentStem, "run-abc", "run-0", "session.jsonl")
	elsewhere := "/capturing-host/sessions/encoded-cwd/"
	tests := []struct {
		name       string
		recorded   string
		wantParent string
	}{
		{
			name:       "recorded parent is the run's parent",
			recorded:   elsewhere + parentStem + ".jsonl",
			wantParent: "pi:parent-uuid",
		},
		{
			name:       "recorded parent is another transcript",
			recorded:   elsewhere + "2026-10-09T09-00-00-000Z_other-uuid.jsonl",
			wantParent: "pi:2026-10-09T09-00-00-000Z_other-uuid",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writeSourceFile(t, childPath, piChildFixture(t, "child-uuid", tt.recorded))
			child, _, err := parsePiLikeSession(t.Context(), childPath, "proj", "local", AgentPi, "pi:")
			require.NoError(t, err)
			require.NotNil(t, child)
			assert.Equal(t, tt.wantParent, child.ParentSessionID)
			assert.Equal(t, RelSubagent, child.RelationshipType)
		})
	}
}
