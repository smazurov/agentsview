package postgres

import (
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
)

func TestCheckpointRespectsContentPolicy(t *testing.T) {
	t.Parallel()
	s := &RawProjectionStore{}
	before := s.checkpointKey("source")
	s.options.Content.BlockedResultCategories = ingest.BlockedCategorySet([]string{"Read", "Glob"})
	require.NotEqual(t, before, s.checkpointKey("source"))
	data := rawderive.ParsedManifest{Outcome: parser.ParseOutcome{Results: []parser.ParseResultOutcome{{}}}}
	require.True(t, s.keepCheckpoint(data))
	r := &data.Outcome.Results[0].Result
	r.Messages = []parser.ParsedMessage{{ToolCalls: []parser.ParsedToolCall{{ToolUseID: "call", Category: "Read"}}}, {ToolResults: []parser.ParsedToolResult{{ToolUseID: "call", ContentText: "private"}}}}
	require.False(t, s.keepCheckpoint(data))
	r.Messages[0].ToolCalls[0].Category = "Bash"
	require.True(t, s.keepCheckpoint(data))
	r.Messages[1].ToolResults[0].ToolUseID = "unknown"
	require.False(t, s.keepCheckpoint(data))
	r.Messages = nil
	s.options.Content.ArchiveContent = config.ArchiveContentUsage
	require.False(t, s.keepCheckpoint(data))
}

func TestFingerprintAcrossProcesses(t *testing.T) {
	if mode := os.Getenv("AV_FINGERPRINT_HELPER"); mode != "" {
		if mode == "other-first" {
			require.NoError(t, gob.NewEncoder(io.Discard).Encode(struct{ Other string }{"other"}))
		}
		digest, _, err := fingerprintMessages([]db.Message{{Content: "sample", ToolCalls: []db.ToolCall{{ToolName: "read"}}}}, 0)
		require.NoError(t, err)
		fmt.Printf("%x\n", digest)
		return
	}
	run := func(mode string) string {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFingerprintAcrossProcesses$")
		cmd.Env = append(os.Environ(), "AV_FINGERPRINT_HELPER="+mode)
		output, err := cmd.Output()
		require.NoError(t, err)
		return string(output)
	}
	require.Equal(t, run("first"), run("other-first"))
}

func TestFingerprintPrefix(t *testing.T) {
	messages := []db.Message{{Content: "first"}, {Content: "second"}}
	prior, _, err := fingerprintMessages(messages[:1], 0)
	require.NoError(t, err)
	_, prefix, err := fingerprintMessages(messages, 1)
	require.NoError(t, err)
	require.Equal(t, prior[9:], prefix)
}

func TestFingerprintUsagePresence(t *testing.T) {
	zero := 0
	a, err := usageFingerprint([]db.UsageEvent{{}})
	require.NoError(t, err)
	b, err := usageFingerprint([]db.UsageEvent{{MessageOrdinal: &zero}})
	require.NoError(t, err)
	require.NotEqual(t, a, b)
}
