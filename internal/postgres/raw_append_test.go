package postgres

import (
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"testing"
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
