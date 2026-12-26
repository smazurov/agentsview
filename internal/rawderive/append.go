package rawderive

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
)

const checkpointWireLimit = 64 << 20

// The hot entry avoids reading the durable checkpoint on each append.
type appendCache struct {
	mu   sync.Mutex
	last *appendCheckpoint
}
type appendCheckpoint struct {
	manifest rawsync.CanonicalManifest
	version  string
	proof    parser.HostedAppendProof
	data     []byte
}

func primaryAppendEntry(m rawsync.CanonicalManifest) int {
	if parser.HostedAppends(m.Manifest.Provider) == nil || m.Manifest.Kind != rawsync.ManifestSnapshot {
		return -1
	}
	index := -1
	for i, e := range m.Manifest.Entries {
		// Project-level siblings can change fork lineage even if the
		// sibling itself is unchanged.
		if strings.HasSuffix(e.Path, ".jsonl") {
			if !parser.HostedAppends(m.Manifest.Provider).AcceptSource(SourceKeyEndsWithEntry(m.Manifest.SourceKey, e.Path), len(m.Manifest.Entries)) {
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
	i := primaryAppendEntry(m)
	if i < 0 || a.Provider != b.Provider || primaryAppendEntry(c.manifest) != i || a.ConfiguredRootID != b.ConfiguredRootID || a.SourceKey != b.SourceKey || a.SchemaVersion != b.SchemaVersion || len(a.Entries) != len(b.Entries) {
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

func boundedProof(p *parser.HostedAppendProof) bool {
	if p == nil || len(p.HashState) == 0 || len(p.HashState) > 256 {
		return false
	}
	data, err := json.Marshal(p)
	return err == nil && len(data) <= 256<<10
}

func makeCheckpoint(m rawsync.CanonicalManifest, version string, p ParsedManifest) *appendCheckpoint {
	if !boundedProof(p.proof) || len(m.CanonicalJSON) > 1<<20 {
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

type appendStatus uint8

const (
	appendMiss appendStatus = iota
	appendHit
	appendRejected
)

func (w *Worker) tryAppend(ctx context.Context, m rawsync.CanonicalManifest, version string) (ParsedManifest, appendStatus, error) {
	p, ok := w.Parser.(*SubprocessParser)
	mat, standard := w.Materializer.(Materializer)
	if !ok || !standard || primaryAppendEntry(m) < 0 {
		return ParsedManifest{}, appendMiss, nil
	}
	c := w.appends.load()
	tail, match := c.suffix(m, version, mat.MaxTotalBytes)
	if !match {
		if sink, ok := w.Projection.(CheckpointProjection); ok {
			data, err := sink.LoadAppendCheckpoint(ctx, m)
			if err != nil {
				return ParsedManifest{}, appendMiss, ctx.Err()
			}
			c = restoreCheckpoint(data, m.Identity)
			tail, match = c.suffix(m, version, mat.MaxTotalBytes)
		}
	}
	if !match {
		return ParsedManifest{}, appendMiss, nil
	}
	if err := rawsync.ValidateCanonicalManifest(m); err != nil {
		return ParsedManifest{}, appendMiss, err
	}
	tree, err := mat.Materialize(ctx, tail)
	if err != nil {
		return ParsedManifest{}, appendMiss, err
	}
	delta, parseErr := p.execute(ctx, tree.Root(), parserRequest{Checkpoint: true, Identity: tail.Identity, ManifestID: tail.ManifestID, CanonicalJSON: tail.CanonicalJSON, Prefix: &c.proof})
	if cleanupErr := tree.Cleanup(); cleanupErr != nil {
		return ParsedManifest{}, appendMiss, errors.Join(cleanupErr, tree.Cleanup())
	}
	if parseErr != nil || delta.proof == nil || len(delta.Outcome.Results) != 1 {
		return ParsedManifest{}, appendRejected, ctx.Err()
	}
	reader := flate.NewReader(bytes.NewReader(c.data))
	defer reader.Close()
	base, err := decodeParserOutcome(io.LimitReader(reader, checkpointWireLimit+1))
	if err != nil || len(base.Outcome.Results) != 1 || !parser.HostedAppends(m.Manifest.Provider).Join(ctx, &base.Outcome.Results[0].Result, delta.Outcome.Results[0].Result, *delta.proof) {
		return ParsedManifest{}, appendRejected, ctx.Err()
	}
	base.proof = delta.proof
	return base, appendHit, nil
}

// CheckpointProjection stores the checkpoint with the fenced publication.
// A failed or superseded projection must not advance the resume point.
type CheckpointProjection interface {
	LoadAppendCheckpoint(context.Context, rawsync.CanonicalManifest) ([]byte, error)
	ProjectWithCheckpoint(context.Context, JobLease, rawsync.CanonicalManifest, ParsedManifest, []byte) error
}

type checkpointHeader struct {
	Version    string
	ManifestID string
	Manifest   []byte
	Proof      parser.HostedAppendProof
}

// MaxCheckpointBytes includes the manifest, parser state and checksum.
const MaxCheckpointBytes = 18 << 20

func (c *appendCheckpoint) marshal() []byte {
	if c == nil {
		return nil
	}
	header, err := json.Marshal(checkpointHeader{c.version, c.manifest.ManifestID, c.manifest.CanonicalJSON, c.proof})
	if err != nil || len(header)+len(c.data)+36 > MaxCheckpointBytes {
		return nil
	}
	b := make([]byte, 36, 36+len(header)+len(c.data))
	binary.BigEndian.PutUint32(b[32:], uint32(len(header)))
	b = append(b, header...)
	b = append(b, c.data...)
	sum := sha256.Sum256(b[32:])
	copy(b, sum[:])
	return b
}

func restoreCheckpoint(b []byte, id rawsync.AuthIdentity) *appendCheckpoint {
	if len(b) < 36 || len(b) > MaxCheckpointBytes || sha256.Sum256(b[32:]) != [32]byte(b[:32]) {
		return nil
	}
	n := int(binary.BigEndian.Uint32(b[32:36]))
	if n <= 0 || n > 2<<20 || n >= len(b)-36 {
		return nil
	}
	var h checkpointHeader
	if json.Unmarshal(b[36:36+n], &h) != nil || !boundedProof(&h.Proof) {
		return nil
	}
	m, err := rawsync.ParseCanonicalManifest(id, h.ManifestID, h.Manifest, rawsync.DefaultManifestLimits())
	if err != nil || primaryAppendEntry(m) < 0 {
		return nil
	}
	return &appendCheckpoint{m, h.Version, h.Proof, b[36+n:]}
}
