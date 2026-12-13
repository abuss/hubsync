package hub

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/protocol"
)

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	dir := t.TempDir()
	db, err := OpenDB(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	blobs, err := blobstore.New(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	return NewEngine(db, blobs)
}

func putBlob(t *testing.T, e *Engine, content string) string {
	t.Helper()
	h := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content)))
	if err := e.Blobs.Put(bytes.NewReader([]byte(content)), h); err != nil {
		t.Fatal(err)
	}
	return h
}

func headOf(t *testing.T, e *Engine, path string) (HeadRow, bool) {
	t.Helper()
	var h HeadRow
	var deleted int
	err := e.DB.QueryRow(`SELECT path, seq, COALESCE(hash,''), COALESCE(size,0), COALESCE(mode,0), deleted FROM head WHERE path=?`, path).
		Scan(&h.Path, &h.Seq, &h.Hash, &h.Size, &h.Mode, &deleted)
	if err == sql.ErrNoRows {
		return HeadRow{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	h.Deleted = deleted == 1
	return h, true
}

func TestApplySyncAdd(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "content-a")
	resp, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 9, Mode: 0o644}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.ServerSeq != 1 {
		t.Errorf("ServerSeq = %d, want 1", resp.ServerSeq)
	}
	if len(resp.Ops) != 1 || resp.Ops[0].Op != "put" || resp.Ops[0].Path != "proj/a.txt" {
		t.Errorf("ops = %+v", resp.Ops)
	}
	head, ok := headOf(t, e, "proj/a.txt")
	if !ok {
		t.Fatal("head row missing")
	}
	if head.Hash != h || head.Size != 9 || head.Mode != 0o644 || head.Deleted {
		t.Errorf("head = %+v", head)
	}
	var actor string
	e.DB.QueryRow(`SELECT actor FROM changes WHERE seq=1`).Scan(&actor)
	if actor != "c1" {
		t.Errorf("actor = %q, want c1", actor)
	}
}

func TestApplySyncPathTraversalRejected(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "x")
	_, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "../evil", Hash: h, Size: 1}},
	})
	if err == nil {
		t.Fatal("expected error for traversal path")
	}
	if _, ok := headOf(t, e, "proj/../evil"); ok {
		t.Error("head row written for traversal path")
	}
	if _, ok := headOf(t, e, "evil"); ok {
		t.Error("head row written outside folder")
	}
}

func TestApplySyncOverwriteLogged(t *testing.T) {
	e := newTestEngine(t)
	h0 := putBlob(t, e, "version-0")
	h1 := putBlob(t, e, "version-1")
	h2 := putBlob(t, e, "version-2")
	// x pushes v1 (base empty → fresh add).
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "x", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h1, Size: 9}},
	}); err != nil {
		t.Fatal(err)
	}
	// y still on v0 pushes v2: head (h1) != y's baseHash (h0) → conflict,
	// y's op wins (later arrival) and the overwrite is logged.
	resp, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "y", Folder: "proj",
		Mods: []protocol.FileOp{{Path: "a.txt", Hash: h2, Size: 9, BaseHash: h0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Rejected) != 0 {
		t.Errorf("LWW overwrite must not be rejected: %+v", resp.Rejected)
	}
	var count int
	var replaced string
	e.DB.QueryRow(`SELECT COUNT(*), COALESCE(MAX(replaced_hash),'') FROM overwrites`).Scan(&count, &replaced)
	if count != 1 {
		t.Errorf("overwrites = %d, want 1", count)
	}
	if replaced != h1 {
		t.Errorf("replaced_hash = %q, want %q", replaced, h1)
	}
	var actor string
	e.DB.QueryRow(`SELECT actor FROM overwrites`).Scan(&actor)
	if actor != "y" {
		t.Errorf("overwrite actor = %q, want y", actor)
	}
	head, _ := headOf(t, e, "proj/a.txt")
	if head.Hash != h2 {
		t.Error("later arrival must win (LWW)")
	}
}

func TestApplySyncDeleteCompareAndSwap(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "del-me")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 6}},
	}); err != nil {
		t.Fatal(err)
	}
	// wrong expected hash → rejected, head unchanged
	resp, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Dels: []protocol.DelOp{{Path: "a.txt", ExpectedHash: "sha256:wrong"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Rejected) != 1 {
		t.Fatalf("rejected = %+v, want 1", resp.Rejected)
	}
	head, _ := headOf(t, e, "proj/a.txt")
	if head.Deleted {
		t.Error("head deleted despite hash mismatch")
	}
	// correct hash → tombstone
	resp, err = e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Dels: []protocol.DelOp{{Path: "a.txt", ExpectedHash: h}},
	})
	if err != nil {
		t.Fatal(err)
	}
	head, _ = headOf(t, e, "proj/a.txt")
	if !head.Deleted {
		t.Error("head not deleted after matching delete")
	}
	var op string
	var hash sql.NullString
	e.DB.QueryRow(`SELECT op, hash FROM changes WHERE seq=?`, resp.ServerSeq).Scan(&op, &hash)
	if op != "del" || hash.Valid {
		t.Errorf("tombstone row = op:%q hash:%v", op, hash)
	}
}

func TestApplySyncBlobMissingRejected(t *testing.T) {
	e := newTestEngine(t)
	fakeHash := "sha256:" + "0000000000000000000000000000000000000000000000000000000000000000"
	resp, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "ghost.txt", Hash: fakeHash, Size: 3}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Rejected) != 1 || resp.Rejected[0].Reason != "blob missing" {
		t.Errorf("rejected = %+v", resp.Rejected)
	}
	if _, ok := headOf(t, e, "proj/ghost.txt"); ok {
		t.Error("head row written for missing blob")
	}
}

func TestApplySyncStaleCursorRescan(t *testing.T) {
	e := newTestEngine(t)
	tx := e.DB
	for i := 0; i < 6000; i++ {
		if _, err := tx.Exec(`INSERT INTO changes (op, path, hash, size, mode, actor, ts) VALUES ('put', 'proj/f.txt', 'sha256:x', 1, 0, 'c1', 1)`); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := e.ApplySync(protocol.SyncRequest{ClientID: "c1", Folder: "proj", CursorSeq: 0})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.RescanRequired {
		t.Error("RescanRequired = false with 6000 pending ops (> 5000 window)")
	}
	if len(resp.Ops) > 5000 {
		t.Errorf("ops returned = %d, want <= 5000", len(resp.Ops))
	}
}

func TestApplySyncClientFolderRegistered(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "reg")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c9", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "r.txt", Hash: h, Size: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	var cursor int64
	err := e.DB.QueryRow(`SELECT cursor_seq FROM client_folders WHERE client_id='c9' AND folder='proj'`).Scan(&cursor)
	if err != nil {
		t.Errorf("client_folders row missing: %v", err)
	}
}

func TestOpsSince(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "ops")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{
			{Path: "a.txt", Hash: h, Size: 3},
			{Path: "b.txt", Hash: h, Size: 3},
			{Path: "c.txt", Hash: h, Size: 3},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ops, _, rescan, err := e.OpsSince("proj", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 || rescan {
		t.Errorf("ops=%d rescan=%v, want 3 false", len(ops), rescan)
	}
	for i := 1; i < len(ops); i++ {
		if ops[i].Seq <= ops[i-1].Seq {
			t.Errorf("ops not seq-ordered: %+v", ops)
		}
	}
	ops2, _, _, err := e.OpsSince("proj", 3, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops2) != 0 {
		t.Errorf("ops since max cursor = %d, want 0", len(ops2))
	}
}

func TestOpsSinceStaleCursorBeyondLog(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "ops")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	// Hub log was reset/replaced: a client cursor ahead of every retained
	// seq must trigger a rescan, not a silent skip.
	ops, _, rescan, err := e.OpsSince("proj", 9, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 0 || !rescan {
		t.Errorf("ops=%d rescan=%v, want 0 true", len(ops), rescan)
	}
}

func TestSubscribeWakesOnApply(t *testing.T) {
	e := newTestEngine(t)
	type result struct {
		resp *protocol.SyncResponse
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		resp, err := e.Subscribe(context.Background(), "c1", map[string]int64{"proj": 0}, 5*time.Second)
		ch <- result{resp, err}
	}()
	time.Sleep(150 * time.Millisecond) // let the subscriber settle into its wait
	h := putBlob(t, e, "wake-me")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "w.txt", Hash: h, Size: 7}},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if len(r.resp.Ops) != 1 || r.resp.Ops[0].Path != "proj/w.txt" {
			t.Errorf("ops = %+v, want 1 op for proj/w.txt", r.resp.Ops)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe did not wake on ApplySync")
	}
}

func TestSubscribeTimeoutEmpty(t *testing.T) {
	e := newTestEngine(t)
	if _, err := e.DB.Exec(`INSERT INTO clients (id, token_hash, state) VALUES ('c1','x','active')`); err != nil {
		t.Fatal(err)
	}
	resp, err := e.Subscribe(context.Background(), "c1", map[string]int64{"proj": 0}, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Ops) != 0 || resp.RescanRequired {
		t.Errorf("timeout response = %+v, want empty", resp)
	}
	// Subscribing is liveness: an idle client must still show as seen.
	var seen int64
	if err := e.DB.QueryRow(`SELECT last_seen FROM clients WHERE id='c1'`).Scan(&seen); err != nil {
		t.Fatal(err)
	}
	if seen == 0 {
		t.Error("Subscribe did not update last_seen")
	}
}

func TestSubscribeCarriesCommand(t *testing.T) {
	e := newTestEngine(t)
	if _, err := e.DB.Exec(`INSERT INTO clients (id, token_hash) VALUES ('c1','x')`); err != nil {
		t.Fatal(err)
	}
	if err := e.IssueCommand("c1", "trigger_sync"); err != nil {
		t.Fatal(err)
	}
	resp, err := e.Subscribe(context.Background(), "c1", map[string]int64{"proj": 0}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Commands) != 1 || resp.Commands[0].Cmd != "trigger_sync" {
		t.Errorf("commands = %+v, want trigger_sync", resp.Commands)
	}
	resp2, err := e.Subscribe(context.Background(), "c1", map[string]int64{"proj": 0}, 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp2.Commands) != 0 {
		t.Errorf("commands not consumed: %+v", resp2.Commands)
	}
	if err := e.IssueCommand("c1", "bogus"); err == nil {
		t.Error("expected error for invalid command")
	}
}

func TestManifestAndFolders(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "mf")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{
			{Path: "a.txt", Hash: h, Size: 2},
			{Path: "sub/b.txt", Hash: h, Size: 2},
		},
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := e.Manifest("proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Errorf("manifest rows = %d, want 2", len(rows))
	}
	folders, err := e.Folders()
	if err != nil {
		t.Fatal(err)
	}
	if len(folders) != 1 || folders[0].Folder != "proj" || folders[0].Entries != 2 || folders[0].LastSeq != 2 {
		t.Errorf("folders = %+v, want proj entries=2 lastSeq=2", folders)
	}
}

// Puts carry the sender's mtime through the change log and the manifest, so
// receivers can restore it (tools like make/rsync depend on it).
func TestSyncCarriesMTime(t *testing.T) {
	e := newTestEngine(t)
	if _, err := e.DB.Exec(`INSERT INTO clients (id, token_hash) VALUES ('c1','x')`); err != nil {
		t.Fatal(err)
	}
	h := putBlob(t, e, "mtime")
	const mt = 1700000000
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "m.txt", Hash: h, Size: 5, MTime: mt}},
	}); err != nil {
		t.Fatal(err)
	}
	ops, _, _, err := e.OpsSince("proj", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 1 || ops[0].MTime != mt {
		t.Errorf("ops = %+v, want MTime %d", ops, mt)
	}
	rows, err := e.Manifest("proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].MTime != mt {
		t.Errorf("manifest = %+v, want MTime %d", rows, mt)
	}
}

func TestClientsPending(t *testing.T) {
	e := newTestEngine(t)
	if _, err := e.DB.Exec(`INSERT INTO clients (id, token_hash) VALUES ('c1','x')`); err != nil {
		t.Fatal(err)
	}
	h := putBlob(t, e, "p")
	for _, f := range []struct{ folder, name string }{
		{"proj", "a"}, {"other", "b"}, {"proj", "c"},
		{"a%b", "d"}, {"aXb", "e"}, {"other", "f"},
	} {
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "c1", Folder: f.folder,
			Adds: []protocol.FileOp{{Path: f.name + ".txt", Hash: h, Size: 3}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Park c1's proj cursor after its first row: only the proj rows after
	// that count, and a folder named like a wildcard must not match others.
	if _, err := e.DB.Exec(`UPDATE client_folders SET cursor_seq=1 WHERE client_id='c1' AND folder='proj'`); err != nil {
		t.Fatal(err)
	}
	clients, err := e.Clients()
	if err != nil {
		t.Fatal(err)
	}
	if len(clients) != 1 || clients[0].ID != "c1" {
		t.Fatalf("clients = %+v", clients)
	}
	want := map[string]int64{"proj": 1, "other": 2, "a%b": 1, "aXb": 1}
	if !reflect.DeepEqual(clients[0].Pending, want) {
		t.Errorf("pending = %v, want %v", clients[0].Pending, want)
	}
}
