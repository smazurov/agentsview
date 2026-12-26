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
	mu    sync.Mutex
	last  *appendCheckpoint
	older []*appendCheckpoint
	warm  *ParsedManifest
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
			if m.Manifest.Provider == parser.AgentCodex && (e.Path == parser.CodexSessionIndexFilename || strings.HasSuffix(e.Path, "/"+parser.CodexSessionIndexFilename)) {
				continue
			}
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
	if b.Provider == parser.AgentCodex && e.ModTimeNS < old.ModTimeNS {
		return rawsync.CanonicalManifest{}, false
	}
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

func sameAppendSource(a, b rawsync.CanonicalManifest) bool {
	x, y := a.Manifest, b.Manifest
	return a.Identity == b.Identity && x.Provider == y.Provider && x.ConfiguredRootID == y.ConfiguredRootID && x.SourceKey == y.SourceKey
}

func (c *appendCache) lookup(m rawsync.CanonicalManifest) *appendCheckpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last != nil && sameAppendSource(c.last.manifest, m) {
		return c.last
	}
	for _, entry := range c.older {
		if sameAppendSource(entry.manifest, m) {
			return entry
		}
	}
	return nil
}

// Join mutates the base. A concurrent reader must restore the immutable
// compressed frames rather than share the same mutable parser state.
func (c *appendCache) take(cp *appendCheckpoint) *ParsedManifest {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last != cp {
		return nil
	}
	base := c.warm
	c.warm = nil
	return base
}

// Multiple active sources share the original compressed byte budget.
// Limit the number of manifests separately, including oversized markers.
func (c *appendCache) publish(m rawsync.CanonicalManifest, next *appendCheckpoint, warm *ParsedManifest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	remaining := 16 << 20
	if next != nil {
		remaining -= len(next.data)
	}
	var keep []*appendCheckpoint
	for _, entry := range append([]*appendCheckpoint{c.last}, c.older...) {
		if entry == nil || sameAppendSource(entry.manifest, m) || len(entry.data) > remaining {
			continue
		}
		keep = append(keep, entry)
		remaining -= len(entry.data)
		if len(keep) == 3 {
			break
		}
	}
	c.last, c.older, c.warm = next, keep, warm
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

// Each frame stores compressed and uncompressed lengths. Bound the whole
// chain, including the one-shot corrections needed for a cold replay.
const checkpointFrames = 16

func checkpointSize(data []byte) (int, int, bool) {
	count, total := 0, 0
	for len(data) > 0 {
		if len(data) < 8 || count >= checkpointFrames {
			return 0, 0, false
		}
		n := int(binary.BigEndian.Uint32(data))
		wire := int(binary.BigEndian.Uint32(data[4:]))
		if n <= 0 || n > len(data)-8 || wire <= 0 || wire > checkpointWireLimit-total {
			return 0, 0, false
		}
		data = data[8+n:]
		total += wire
		count++
	}
	return count, total, true
}

func makeCheckpoint(m rawsync.CanonicalManifest, version string, p ParsedManifest, prior []byte) *appendCheckpoint {
	if !boundedProof(p.proof) || len(m.CanonicalJSON) > 1<<20 {
		return nil
	}
	_, used, ok := checkpointSize(prior)
	if !ok {
		return nil
	}
	var b checkpointBuffer
	b.Write(make([]byte, 8))
	z, _ := flate.NewWriter(&b, flate.BestSpeed)
	w := &parserOutputWriter{dst: z, remaining: int64(checkpointWireLimit - used)}
	err := encodeParserOutcome(w, p)
	closeErr := z.Close()
	if errors.Is(err, ErrSizeLimit) || errors.Is(closeErr, ErrSizeLimit) || b.Len()+len(prior) > 16<<20 {
		return &appendCheckpoint{manifest: m, version: version}
	}
	if err != nil || closeErr != nil {
		return nil
	}
	binary.BigEndian.PutUint32(b.Bytes(), uint32(b.Len()-8))
	binary.BigEndian.PutUint32(b.Bytes()[4:], uint32(checkpointWireLimit-used-int(w.remaining)))
	return &appendCheckpoint{m, version, *p.proof, slices.Concat(prior, b.Bytes())}
}

func (c *appendCheckpoint) replay(ctx context.Context) (ParsedManifest, bool) {
	var base ParsedManifest
	for data := c.data; len(data) > 0; {
		n := int(binary.BigEndian.Uint32(data))
		wire := int(binary.BigEndian.Uint32(data[4:]))
		r := flate.NewReader(bytes.NewReader(data[8 : 8+n]))
		limited := &io.LimitedReader{R: r, N: int64(wire) + 1}
		parsed, err := decodeParserOutcome(limited)
		closeErr := r.Close()
		if err != nil || closeErr != nil || limited.N != 1 || parsed.proof == nil || len(parsed.Outcome.Results) != 1 {
			return ParsedManifest{}, false
		}
		if base.proof == nil {
			base = parsed
		} else if !parser.HostedAppends(c.manifest.Manifest.Provider).Join(ctx, &base.Outcome.Results[0].Result, parsed.Outcome.Results[0].Result, *parsed.proof) {
			return ParsedManifest{}, false
		}
		data = data[8+n:]
	}
	return base, base.proof != nil
}

type appendStatus uint8

const (
	appendMiss appendStatus = iota
	appendHit
	appendRejected
	appendOversized
)

func (w *Worker) tryAppend(ctx context.Context, m rawsync.CanonicalManifest, version string) (ParsedManifest, appendStatus, error) {
	p, ok := w.Parser.(*SubprocessParser)
	mat, standard := w.Materializer.(Materializer)
	if !ok || !standard || primaryAppendEntry(m) < 0 {
		return ParsedManifest{}, appendMiss, nil
	}
	c := w.appends.lookup(m)
	tail, match := c.suffix(m, version, mat.MaxTotalBytes)
	if match && c.data == nil {
		return ParsedManifest{}, appendOversized, nil
	}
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
	frames, _, valid := checkpointSize(c.data)
	if !valid || frames == 0 {
		return ParsedManifest{}, appendRejected, nil
	}
	// Save the suffix before Join changes ordinals or consumes tool updates.
	var next *appendCheckpoint
	if frames < checkpointFrames {
		next = makeCheckpoint(m, version, delta, c.data)
	}
	var base ParsedManifest
	if warm := w.appends.take(c); warm != nil {
		base = *warm
	} else {
		var ok bool
		base, ok = c.replay(ctx)
		if !ok {
			return ParsedManifest{}, appendRejected, ctx.Err()
		}
	}
	if !parser.HostedAppends(m.Manifest.Provider).Join(ctx, &base.Outcome.Results[0].Result, delta.Outcome.Results[0].Result, *delta.proof) {
		return ParsedManifest{}, appendRejected, ctx.Err()
	}
	base.proof = delta.proof
	parser.RefreshHostedProof(m.Manifest.Provider, base.proof, base.Outcome.Results[0].Result)
	if next != nil && next.data != nil && boundedProof(base.proof) {
		next.proof = *base.proof
		base.checkpoint = next
	}
	return base, appendHit, nil
}

// CheckpointProjection stores the checkpoint with the fenced publication.
// A failed or superseded projection must not advance the resume point.
type CheckpointProjection interface {
	LoadAppendCheckpoint(context.Context, rawsync.CanonicalManifest) ([]byte, error)
	ProjectWithCheckpoint(context.Context, JobLease, rawsync.CanonicalManifest, ParsedManifest, []byte) error
}

const checkpointFormat = 3

type checkpointHeader struct {
	Format     int
	Version    string
	ManifestID string
	Manifest   []byte
	Proof      parser.HostedAppendProof
}

// MaxCheckpointBytes includes the manifest, parser state and checksum.
const MaxCheckpointBytes = 18 << 20

func (c *appendCheckpoint) marshal() []byte {
	if c == nil || c.data == nil {
		return nil
	}
	header, err := json.Marshal(checkpointHeader{checkpointFormat, c.version, c.manifest.ManifestID, c.manifest.CanonicalJSON, c.proof})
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
	if json.Unmarshal(b[36:36+n], &h) != nil || h.Format != checkpointFormat || !boundedProof(&h.Proof) {
		return nil
	}
	m, err := rawsync.ParseCanonicalManifest(id, h.ManifestID, h.Manifest, rawsync.DefaultManifestLimits())
	if err != nil || primaryAppendEntry(m) < 0 {
		return nil
	}
	return &appendCheckpoint{m, h.Version, h.Proof, b[36+n:]}
}
