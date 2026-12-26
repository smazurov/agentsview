package parser

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"hash"
	"io"
	"os"
)

// HostedAppendProof is private to the isolated parser and its bounded cache.
type HostedAppendProof struct {
	Linear             *ClaudeLinearCheckpoint
	HashState          []byte
	Parent             string
	Cursor             []byte
	Ordinal            int
	Model, Cwd         string
	Effort, Visible    string
	Pending, Reasoning *int
	Usage              []ParsedMessageTokenUsageUpdate
	ToolUpdates        []ParsedToolCallUpdate
}

// HostedAppender validates a complete snapshot and merges only proven continuations.
type HostedAppender interface {
	AcceptSource(bound bool, entries int) bool
	Check(context.Context, string, ParseResult, *HostedAppendProof) *HostedAppendProof
	Join(context.Context, *ParseResult, ParseResult, HostedAppendProof) bool
}

// HostedResumer parses suffixes that lack a standalone session header.
// Other providers parse the suffix normally before checking its ancestry.
type HostedResumer interface {
	Resume(context.Context, string, HostedAppendProof) (ParseResult, *HostedAppendProof)
}

func HostedAppends(agent AgentType) HostedAppender {
	if IsPiRawCaptureAgent(agent) {
		return piAppend{plainIDs: agent != AgentPi}
	}
	switch agent {
	case AgentClaude:
		return claudeAppend{}
	case AgentCodex:
		return codexAppend{}
	}
	return nil
}

// The source is immutable inside the sandbox. Hash exactly the bytes
// consumed by the parser, including line endings and ignored records.
type appendStream struct {
	*bufio.Scanner
	file *os.File
	info os.FileInfo
	h    hash.Hash
}

func openAppendStream(path string, prior *HostedAppendProof) *appendStream {
	h := sha256.New()
	if prior != nil && h.(encoding.BinaryUnmarshaler).UnmarshalBinary(prior.HashState) != nil {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil
	}
	reader := io.TeeReader(f, h)

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, 4<<20)
	scanner.Split(func(data []byte, eof bool) (int, []byte, error) {
		advance, token, err := bufio.ScanLines(data, eof)
		if eof && advance > 0 && data[advance-1] != '\n' {
			return 0, nil, io.ErrUnexpectedEOF
		}
		return advance, token, err
	})
	return &appendStream{scanner, f, info, h}
}

func (s *appendStream) finish(p *HostedAppendProof, file *FileInfo) *HostedAppendProof {
	if s.Err() != nil {
		return nil
	}
	digest := hex.EncodeToString(s.h.Sum(nil))
	if file.Hash != "" && digest != file.Hash {
		return nil
	}
	state, err := s.h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return nil
	}
	p.HashState = state
	file.Hash = digest
	file.Size = s.info.Size()
	file.Mtime = s.info.ModTime().UnixNano()
	return p
}

type singleTranscript struct{}

func (singleTranscript) AcceptSource(_ bool, entries int) bool { return entries == 1 }

func eligibleTranscript(r ParseResult) bool {
	s := r.Session
	return !s.IsTruncated && s.MalformedLines == 0 && s.ParentSessionID == "" && s.RelationshipType == "" && s.FirstMessage != "" && !s.EndedAt.IsZero() && len(r.Messages) > 0 && s.MessageCount == len(r.Messages)
}

func joinTranscript(ctx context.Context, base *ParseResult, tail ParseResult, proof HostedAppendProof) bool {
	s := &base.Session
	if !eligibleTranscript(*base) || (len(tail.Messages) == 0 && tail.Session.File.Size == 0) || proof.Ordinal != len(base.Messages)+len(tail.Messages) {
		return false
	}
	end := s.EndedAt
	for i, m := range tail.Messages {
		if m.Timestamp.Before(end) || m.Ordinal != len(base.Messages)+i {
			return false
		}
		end = m.Timestamp
	}
	if accumulateMessageTokenUsageContext(ctx, s, tail.Messages) != nil {
		return false
	}
	s.EndedAt = end
	s.MessageCount = proof.Ordinal
	s.UserMessageCount += tail.Session.UserMessageCount
	s.File.Size += tail.Session.File.Size
	s.File.Mtime = tail.Session.File.Mtime
	s.File.Hash = tail.Session.File.Hash
	base.Messages = append(base.Messages, tail.Messages...)
	return true
}

// RefreshHostedProof discards one-shot corrections and saves the new usage targets.
func RefreshHostedProof(agent AgentType, p *HostedAppendProof, r ParseResult) {
	if agent == AgentCodex {
		p.Usage = nil
		p.ToolUpdates = nil
		codexTargets(p, r.Messages)
	}
}
