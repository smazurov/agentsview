package rawderive

import (
	"bytes"
	"compress/flate"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
)

const checkpointWireLimit = 64 << 20

// Keep one bounded, compressed parser result per worker. It is deliberately
// volatile: no second durable copy of transcripts outside custody or the
// configured archive policy. A restart or eviction costs a full parse.
type appendCache struct {
	mu   sync.Mutex
	last *appendCheckpoint
}
type appendCheckpoint struct {
	manifest rawsync.CanonicalManifest
	version  string
	proof    parser.ClaudeAppendProof
	data     []byte
}

func primaryClaudeEntry(m rawsync.CanonicalManifest) int {
	if m.Manifest.Provider != parser.AgentClaude || m.Manifest.Kind != rawsync.ManifestSnapshot {
		return -1
	}
	index := -1
	for i, e := range m.Manifest.Entries {
		// Project-level siblings can change fork lineage even if the
		// sibling itself is unchanged.
		if strings.HasSuffix(e.Path, ".jsonl") {
			if !SourceKeyEndsWithEntry(m.Manifest.SourceKey, e.Path) {
				return -1
			}
			if index >= 0 {
				return -1
			}
			index = i
		}
	}
	return index
}

// Object boundaries are part of the proof. Even an equal-length replacement
// or a changed companion invalidates the prefix.
func (c *appendCheckpoint) suffix(m rawsync.CanonicalManifest, version string, limit int64) (rawsync.CanonicalManifest, bool) {
	if c == nil || c.version != version || c.manifest.Identity != m.Identity {
		return rawsync.CanonicalManifest{}, false
	}
	a, b := c.manifest.Manifest, m.Manifest
	i := primaryClaudeEntry(m)
	if i < 0 || a.ConfiguredRootID != b.ConfiguredRootID || a.SourceKey != b.SourceKey || a.SchemaVersion != b.SchemaVersion || len(a.Entries) != len(b.Entries) {
		return rawsync.CanonicalManifest{}, false
	}
	for j, e := range b.Entries {
		if e.Length > limit {
			return rawsync.CanonicalManifest{}, false
		}
		limit -= e.Length
		old := a.Entries[j]
		if e.Path != old.Path || e.Type != old.Type {
			return rawsync.CanonicalManifest{}, false
		}
		if j != i && (e.Length != old.Length || e.ModTimeNS != old.ModTimeNS || !slices.Equal(e.Objects, old.Objects)) {
			return rawsync.CanonicalManifest{}, false
		}
	}
	old, e := a.Entries[i], b.Entries[i]
	if e.Length <= old.Length || len(e.Objects) <= len(old.Objects) || !slices.Equal(e.Objects[:len(old.Objects)], old.Objects) {
		return rawsync.CanonicalManifest{}, false
	}
	e.Length -= old.Length
	e.Objects = e.Objects[len(old.Objects):]
	b.Entries = []rawsync.Entry{e}
	tail, err := rawsync.ValidateAndCanonicalize(m.Identity, b, rawsync.DefaultManifestLimits())
	return tail, err == nil
}

func (c *appendCache) load() *appendCheckpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}

type checkpointBuffer struct{ bytes.Buffer }

func (b *checkpointBuffer) Write(p []byte) (int, error) {
	if len(p) > 16<<20-b.Len() {
		return 0, ErrSizeLimit
	}
	return b.Buffer.Write(p)
}

func makeCheckpoint(m rawsync.CanonicalManifest, version string, p ParsedManifest) *appendCheckpoint {
	if p.proof == nil || len(p.proof.HashState) > 256 || len(p.proof.Parent) > 4096 || len(m.CanonicalJSON) > 1<<20 {
		return nil
	}
	var b checkpointBuffer
	z, _ := flate.NewWriter(&b, flate.BestSpeed)
	err := encodeParserOutcome(&parserOutputWriter{dst: z, remaining: checkpointWireLimit}, p)
	if closeErr := z.Close(); err != nil || closeErr != nil {
		return nil
	}
	return &appendCheckpoint{m, version, *p.proof, b.Bytes()}
}

func (w *Worker) tryAppend(ctx context.Context, m rawsync.CanonicalManifest, version string) (ParsedManifest, bool, error) {
	p, ok := w.Parser.(*SubprocessParser)
	mat, standard := w.Materializer.(Materializer)
	if !ok || !standard || primaryClaudeEntry(m) < 0 {
		return ParsedManifest{}, false, nil
	}
	c := w.appends.load()
	tail, match := c.suffix(m, version, mat.MaxTotalBytes)
	if !match {
		return ParsedManifest{}, false, nil
	}
	if err := rawsync.ValidateCanonicalManifest(m); err != nil {
		return ParsedManifest{}, false, err
	}
	tree, err := mat.Materialize(ctx, tail)
	if err != nil {
		return ParsedManifest{}, false, err
	}
	delta, parseErr := p.execute(ctx, tree.Root(), parserRequest{Checkpoint: true, Identity: tail.Identity, ManifestID: tail.ManifestID, CanonicalJSON: tail.CanonicalJSON, PrefixHash: c.proof.HashState})
	if cleanupErr := tree.Cleanup(); cleanupErr != nil {
		return ParsedManifest{}, false, errors.Join(cleanupErr, tree.Cleanup())
	}
	if parseErr != nil || delta.proof == nil || len(delta.Outcome.Results) != 1 {
		return ParsedManifest{}, false, ctx.Err()
	}
	reader := flate.NewReader(bytes.NewReader(c.data))
	defer reader.Close()
	base, err := decodeParserOutcome(io.LimitReader(reader, checkpointWireLimit+1))
	if err != nil || len(base.Outcome.Results) != 1 || !parser.JoinClaudeAppend(ctx, &base.Outcome.Results[0].Result, delta.Outcome.Results[0].Result, *delta.proof) {
		return ParsedManifest{}, false, ctx.Err()
	}
	base.proof = delta.proof
	return base, true, nil
}
