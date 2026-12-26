//go:build pgtest && linux && (amd64 || arm64) && !race

package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
)

type appendObjectCounter struct {
	rawderive.ObjectStore
	copied int64
}

func (s *appendObjectCounter) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, w io.Writer) (rawsync.ObjectInfo, error) {
	s.copied += ref.Length
	return s.ObjectStore.CopyObject(ctx, tenant, ref, w)
}

func TestHostedAppendPublication(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p, err := rawderive.NewSubprocessParser(time.Minute)
	require.NoError(t, err)
	if err = p.Preflight(ctx); err != nil {
		if os.Getenv("RAW_SANDBOX_REQUIRED") == "1" {
			require.NoError(t, err)
		}
		t.Skip("kernel isolation unavailable")
	}
	var expected string
	for _, resume := range []bool{false, true} {
		f := newProjectionFixture(t)
		f.sink.options.Content.BlockedResultCategories = ingest.BlockedCategorySet([]string{"Read", "Glob"})
		identity, err := rawsync.NewAuthIdentity(f.tenant, "device-a")
		require.NoError(t, err)
		digest := sha256.Sum256([]byte("synthetic"))
		_, err = f.runtime.ExecContext(ctx, `INSERT INTO raw_devices(device_id,display_name,credential_sha256,created_at) VALUES('device-a','device-a',$1,clock_timestamp())`, digest[:])
		require.NoError(t, err)
		add := func(body string) rawsync.ObjectRef {
			b := []byte(body)
			ref := rawCustodyObjectRef(t, b)
			_, err := f.custody.FinalizeObject(ctx, identity, parser.AgentClaude, ref, bytes.NewReader(b))
			require.NoError(t, err)
			return ref
		}
		line := func(i int, parent, role, body string) string {
			return fmt.Sprintf(`{"type":"%s","uuid":"m%d","parentUuid":"%s","sessionId":"demo","timestamp":"2026-01-01T00:00:%02dZ","message":{"role":"%s","content":"%s"}}`+"\n", role, i, parent, i, role, body)
		}
		a := add(line(0, "", "user", "hello") + line(1, "m0", "assistant", strings.Repeat("answer ", 10000)))
		b := add(line(2, "m1", "user", strings.Repeat("q", 60265-len(line(2, "m1", "user", "")))))
		c := add(line(3, "m2", "assistant", "reply"))
		count, size := 1, 100
		if os.Getenv("AGENTSVIEW_TEST_LARGE_APPEND") == "1" {
			count, size = 146, 2600000
		}
		sidecar := add(strings.Repeat("z", size))
		parent := ""
		var history []string
		run := func(capture string, refs []rawsync.ObjectRef, expected int64) string {
			t.Helper()
			m := rawCustodyManifest(capture, parent, rawIngestCapturedAt(), refs...)
			m.Provider = parser.AgentClaude
			m.SourceKey = "/canonical/project/demo.jsonl"
			m.Entries[0].Path = "project/demo.jsonl"
			for j := range count {
				m.Entries = append(m.Entries, rawsync.Entry{Path: fmt.Sprintf("project/demo/tool-results/%03d.txt", j), Type: "file", Length: sidecar.Length, Objects: []rawsync.ObjectRef{sidecar}})
			}
			canonical, err := rawsync.ValidateAndCanonicalize(identity, m, rawsync.DefaultManifestLimits())
			require.NoError(t, err)
			result, err := f.custody.CommitManifest(ctx, identity, m)
			require.NoError(t, err)
			parent = result.Receipt
			_, err = f.sink.SelectSourceGeneration(ctx, canonical, "parser-1")
			require.NoError(t, err)
			store := &appendObjectCounter{ObjectStore: f.objects}
			// A fresh worker on every generation can only resume from PostgreSQL.
			worker, err := rawderive.NewWorker(rawderive.WorkerConfig{Queue: f.jobs, Manifests: rawderive.ManifestLoader{Store: f.objects, Limits: rawsync.DefaultManifestLimits()}, Materializer: rawderive.Materializer{Store: store, BaseDir: t.TempDir(), MaxTotalBytes: rawderive.MaxMaterializedBytes}, Parser: p, Projection: f.sink, Owner: "worker", BatchSize: 1, LeaseDuration: time.Minute, HeartbeatInterval: 10 * time.Second, AttemptTimeout: time.Minute, RetryBase: time.Second, RetryMax: time.Minute, MaxAttempts: 3})
			require.NoError(t, err)
			start := time.Now()
			batch, err := worker.RunBatch(ctx)
			require.NoError(t, err)
			require.Equal(t, 1, batch.Succeeded)
			t.Logf("%s: %d bytes copied, claim through commit %s", capture, store.copied, time.Since(start))
			require.Equal(t, expected, store.copied)
			var id string
			require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT id FROM sessions WHERE provenance_kind='raw'`).Scan(&id))
			var retained string
			require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT captured_session_id FROM raw_session_branches WHERE active`).Scan(&retained))
			history = append(history, retained)
			return id
		}
		first := run("initial", []rawsync.ObjectRef{a}, a.Length+int64(count)*sidecar.Length)
		require.NoError(t, f.sink.SetPin(ctx, "demo", 0, true, "first turn"))
		if !resume {
			// Simulate the same append after losing both optional accelerators.
			_, err = f.runtime.ExecContext(ctx, `UPDATE raw_append_checkpoints SET append_checkpoint=NULL`)
			require.NoError(t, err)
			_, err = f.runtime.ExecContext(ctx, `UPDATE raw_content_revisions SET message_fingerprint=NULL`)
			require.NoError(t, err)
			expected = run("append", []rawsync.ObjectRef{a, b}, a.Length+b.Length+int64(count)*sidecar.Length)
			continue
		}
		_, err = f.admin.ExecContext(ctx, `CREATE FUNCTION reject_prefix() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP='DELETE' OR NEW.ordinal<2 THEN RAISE EXCEPTION 'prefix rewritten'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_prefix BEFORE INSERT OR UPDATE OR DELETE ON messages FOR EACH ROW EXECUTE FUNCTION reject_prefix()`)
		require.NoError(t, err)
		second := run("append", []rawsync.ObjectRef{a, b}, b.Length)
		require.Equal(t, expected, history[1], "full and resumed parses must publish the same immutable revision")
		third := run("again", []rawsync.ObjectRef{a, b, c}, c.Length)
		require.Equal(t, first, second)
		require.Equal(t, second, third)
		_, err = f.admin.ExecContext(ctx, `DROP TRIGGER reject_prefix ON messages`)
		require.NoError(t, err)
		require.NoError(t, f.sink.SetPin(ctx, "demo", 3, true, "appended turn"))
		pins, err := f.sink.pinReferencePage(ctx, third, "")
		require.NoError(t, err)
		require.Len(t, pins, 2)
		require.False(t, pins[1].Unresolved)
		require.False(t, pins[0].Unresolved)
		tx, err := f.runtime.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		for i, id := range history {
			var data []byte
			require.NoError(t, tx.QueryRowContext(ctx, `SELECT payload FROM raw_content_revisions WHERE session_id=$1`, id).Scan(&data))
			require.Equal(t, i > 0, bytes.HasPrefix(data, []byte(deltaMarker)))
			t.Logf("revision %d retained payload: %d bytes", i, len(data))
			payload, err := loadRawPayload(ctx, tx, id)
			require.NoError(t, err)
			require.Len(t, payload.Messages, i+2)
			require.Equal(t, "hello", payload.Messages[0].Content)
		}
		var n int
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE session_id=$1`, third).Scan(&n))
		require.Equal(t, 4, n)
		require.NoError(t, tx.Rollback())
		_, err = f.runtime.ExecContext(ctx, `UPDATE raw_append_checkpoints SET append_checkpoint='broken'::bytea`)
		require.NoError(t, err)
		d := add(line(4, "m3", "user", "another prompt"))
		run("cold", []rawsync.ObjectRef{a, b, c, d}, a.Length+b.Length+c.Length+d.Length+int64(count)*sidecar.Length)
		rewrite := add(line(0, "", "user", "other") + line(1, "m0", "assistant", "changed"))
		rewriteID := run("rewrite", []rawsync.ObjectRef{rewrite, b, c, d}, rewrite.Length+b.Length+c.Length+d.Length+int64(count)*sidecar.Length)

		var retained []byte
		require.NoError(t, f.runtime.QueryRowContext(ctx, `SELECT payload FROM raw_content_revisions WHERE session_id=$1`, rewriteID).Scan(&retained))
		require.False(t, bytes.HasPrefix(retained, []byte(deltaMarker)))
	}
}
