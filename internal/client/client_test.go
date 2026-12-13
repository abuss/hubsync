package client

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/config"
	"hubsync/internal/hub"
	"hubsync/internal/protocol"
)

func testHubHandler(t *testing.T) (http.Handler, *hub.Engine) {
	t.Helper()
	dir := t.TempDir()
	db, err := hub.OpenDB(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	blobs, err := blobstore.New(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	e := hub.NewEngine(db, blobs)
	cfg := hub.ServerConfig{
		AdminToken: "admin",
		Clients: map[string]string{
			"c1": "tok1", "c2": "tok2", "cA": "tokA", "cB": "tokB",
		},
	}
	return hub.Handler(e, cfg), e
}

func newTestHub(t *testing.T) (*httptest.Server, *hub.Engine) {
	t.Helper()
	h, e := testHubHandler(t)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, e
}

func setupClient(t *testing.T, hubURL, id, token, folder string) (*Client, string) {
	t.Helper()
	local := t.TempDir()
	return setupSavedClient(t, hubURL, id, token, folder, local, t.TempDir()), local
}

// setupSavedClient builds a client over an existing local dir and saved index.
func setupSavedClient(t *testing.T, hubURL, id, token, folder, local, dataDir string) *Client {
	t.Helper()
	cfg := &config.ClientConfig{
		Hub:      hubURL,
		ClientID: id,
		Token:    token,
		Sync:     []config.SyncEntry{{Folder: folder, LocalPath: local}},
		DataDir:  dataDir,
		Poll: config.PollConfig{
			RescanInterval:   "10m",
			SettleDebounce:   "200ms",
			FallbackInterval: "5m",
		},
	}
	index, err := LoadIndex(filepath.Join(cfg.DataDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg, index)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func putBlobToEngine(t *testing.T, e *hub.Engine, content string) string {
	t.Helper()
	h := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content)))
	if err := e.Blobs.Put(strings.NewReader(content), h); err != nil {
		t.Fatal(err)
	}
	return h
}

func readLocal(t *testing.T, path string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false
		}
		t.Fatal(err)
	}
	return string(data), true
}

func headDeleted(t *testing.T, e *hub.Engine, path string) bool {
	t.Helper()
	var deleted int
	err := e.DB.QueryRow(`SELECT deleted FROM head WHERE path=?`, path).Scan(&deleted)
	if err != nil {
		t.Fatal(err)
	}
	return deleted == 1
}

func TestClientBootstrapPush(t *testing.T) {
	srv, _ := newTestHub(t)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	time.Sleep(400 * time.Millisecond) // bootstrap + subscribe active
	write(t, local, "note.txt", "hello hub")
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := c.http.Manifest(ctx, "proj")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.Path == "proj/note.txt" && !r.Deleted {
				return // converged
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("file never reached the hub")
}

func TestClientPullsRemoteChange(t *testing.T) {
	srv, e := newTestHub(t)
	h := putBlobToEngine(t, e, "remote-content")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "seed", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "r.txt", Hash: h, Size: 14}},
	}); err != nil {
		t.Fatal(err)
	}
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := readLocal(t, filepath.Join(local, "r.txt")); ok && got == "remote-content" {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("remote change never arrived locally")
}

func TestClientDeletePropagates(t *testing.T) {
	srv, e := newTestHub(t)
	ctx := context.Background()
	cA, localA := setupClient(t, srv.URL, "c1", "tok1", "proj")
	write(t, localA, "a.txt", "gone-soon")
	backdate(t, filepath.Join(localA, "a.txt"))
	if err := cA.SyncFolder(ctx, cA.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	// sanity: file present on hub
	var deleted int
	e.DB.QueryRow(`SELECT deleted FROM head WHERE path='proj/a.txt'`).Scan(&deleted)
	if deleted != 0 {
		t.Fatal("setup failed: file not on hub")
	}
	// delete locally, push again
	if err := os.Remove(filepath.Join(localA, "a.txt")); err != nil {
		t.Fatal(err)
	}
	if err := cA.SyncFolder(ctx, cA.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if !headDeleted(t, e, "proj/a.txt") {
		t.Fatal("delete did not propagate to hub head")
	}
	// fresh client pulls: must NOT receive the file
	cB, localB := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := cB.SyncFolder(ctx, cB.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if _, ok := readLocal(t, filepath.Join(localB, "a.txt")); ok {
		t.Error("fresh client received a deleted file")
	}
}

func TestClientAppliesPauseResume(t *testing.T) {
	srv, e := newTestHub(t)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	time.Sleep(600 * time.Millisecond) // bootstrap + subscribe active
	if err := e.IssueCommand("c1", "pause"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond) // let the client consume pause
	write(t, local, "p.txt", "paused-content")
	time.Sleep(2500 * time.Millisecond) // longer than settle+guard+recheck
	rows, err := c.http.Manifest(ctx, "proj")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Path == "proj/p.txt" && !r.Deleted {
			t.Fatal("client pushed while paused")
		}
	}
	if err := e.IssueCommand("c1", "resume"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		rows, _ := c.http.Manifest(ctx, "proj")
		for _, r := range rows {
			if r.Path == "proj/p.txt" && !r.Deleted {
				return // caught up after resume
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("client did not catch up after resume")
}

func TestClientRescanRequired(t *testing.T) {
	srv, e := newTestHub(t)
	h1 := putBlobToEngine(t, e, "v1")
	h2 := putBlobToEngine(t, e, "v2-longer")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "seed", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h1, Size: 2}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "seed", Folder: "proj",
		Mods: []protocol.FileOp{{Path: "a.txt", Hash: h2, Size: 9, BaseHash: h1}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Compact(1, 0); err != nil { // seq 1 compacted away
		t.Fatal(err)
	}
	// client parked at cursor 1 with empty file set — stale past compaction
	local := t.TempDir()
	cfg := &config.ClientConfig{
		Hub: srv.URL, ClientID: "c1", Token: "tok1",
		Sync:    []config.SyncEntry{{Folder: "proj", LocalPath: local}},
		DataDir: t.TempDir(),
		Poll:    config.PollConfig{RescanInterval: "10m", SettleDebounce: "200ms", FallbackInterval: "5m"},
	}
	index := &Index{Folders: map[string]*FolderState{
		"proj": {Cursor: 1, Files: map[string]FileEntry{}},
	}}
	c, err := New(cfg, index)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SyncFolder(context.Background(), cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	got, ok := readLocal(t, filepath.Join(local, "a.txt"))
	if !ok || got != "v2-longer" {
		t.Errorf("after rescan local = %q (exists=%v), want v2-longer", got, ok)
	}
	if index.Folder("proj").Cursor < 2 {
		t.Errorf("cursor = %d, want >= 2", index.Folder("proj").Cursor)
	}
}

func TestClientLWWAdoptsHubVersion(t *testing.T) {
	srv, e := newTestHub(t)
	ctx := context.Background()
	cA, localA := setupClient(t, srv.URL, "cA", "tokA", "proj")
	write(t, localA, "a.txt", "version-A1")
	backdate(t, filepath.Join(localA, "a.txt"))
	if err := cA.SyncFolder(ctx, cA.cfg.Sync[0]); err != nil { // push A1
		t.Fatal(err)
	}
	cB, localB := setupClient(t, srv.URL, "cB", "tokB", "proj")
	if err := cB.SyncFolder(ctx, cB.cfg.Sync[0]); err != nil { // pull A1
		t.Fatal(err)
	}
	if got, _ := readLocal(t, filepath.Join(localB, "a.txt")); got != "version-A1" {
		t.Fatalf("B setup failed: local = %q", got)
	}
	// divergent edits
	write(t, localA, "a.txt", "version-A2")
	write(t, localB, "a.txt", "version-B2")
	old := time.Now().Add(-5 * time.Second)
	os.Chtimes(filepath.Join(localA, "a.txt"), old, old)
	os.Chtimes(filepath.Join(localB, "a.txt"), old, old)
	if err := cA.SyncFolder(ctx, cA.cfg.Sync[0]); err != nil { // A2 lands first
		t.Fatal(err)
	}
	if err := cB.SyncFolder(ctx, cB.cfg.Sync[0]); err != nil { // B2 arrives later → wins
		t.Fatal(err)
	}
	// A pulls: must adopt the hub (B) version
	if err := cA.SyncFolder(ctx, cA.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	gotA, _ := readLocal(t, filepath.Join(localA, "a.txt"))
	gotB, _ := readLocal(t, filepath.Join(localB, "a.txt"))
	if gotA != "version-B2" {
		t.Errorf("loser A local = %q, want version-B2 (hub version)", gotA)
	}
	if gotB != "version-B2" {
		t.Errorf("winner B local = %q, want version-B2", gotB)
	}
	var count int
	e.DB.QueryRow(`SELECT COUNT(*) FROM overwrites`).Scan(&count)
	if count != 1 {
		t.Errorf("overwrites = %d, want 1", count)
	}
}

// The hub's history was wiped (fresh dataDir): a client whose saved index is
// intact must notice the empty manifest and re-push its files.
func TestClientRepublishesAfterHubWipe(t *testing.T) {
	ctx := context.Background()
	srv1, _ := newTestHub(t)
	c1, local := setupClient(t, srv1.URL, "c1", "tok1", "proj")
	write(t, local, "note.txt", "hello hub")
	old := time.Now().Add(-time.Hour) // pass the in-progress guard
	os.Chtimes(filepath.Join(local, "note.txt"), old, old)
	if err := c1.SyncFolder(ctx, c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}

	srv2, _ := newTestHub(t) // same clients, empty state: the wipe
	c2 := setupSavedClient(t, srv2.URL, "c1", "tok1", "proj", local, c1.cfg.DataDir)
	if err := c2.SyncFolder(ctx, c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	rows, err := c2.http.Manifest(ctx, "proj")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Path == "proj/note.txt" && !r.Deleted {
			return
		}
	}
	t.Fatalf("re-pushed file missing from wiped hub manifest: %v", rows)
}

// Same as above but the saved cursor is 0: neither side's staleness check
// fires (0 is not ahead of an empty log), so the client itself must treat a
// zero cursor with a populated index as a stale index.
func TestStaleIndexZeroCursorRepublishes(t *testing.T) {
	ctx := context.Background()
	srv1, _ := newTestHub(t)
	c1, local := setupClient(t, srv1.URL, "c1", "tok1", "proj")
	write(t, local, "note.txt", "hello hub")
	old := time.Now().Add(-time.Hour)
	os.Chtimes(filepath.Join(local, "note.txt"), old, old)
	if err := c1.SyncFolder(ctx, c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c1.index.Folder("proj").Cursor = 0 // e.g. the failed first round against the fresh hub
	if err := c1.index.Save(filepath.Join(c1.cfg.DataDir, "index.json")); err != nil {
		t.Fatal(err)
	}

	srv2, _ := newTestHub(t)
	c2 := setupSavedClient(t, srv2.URL, "c1", "tok1", "proj", local, c1.cfg.DataDir)
	if err := c2.SyncFolder(ctx, c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	rows, err := c2.http.Manifest(ctx, "proj")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Path == "proj/note.txt" && !r.Deleted {
			return
		}
	}
	t.Fatalf("stale-index client never re-pushed to fresh hub: %v", rows)
}

// A client with no sync entries stays up and subscribed (for later commands)
// without busy-looping.
func TestClientNoSyncEntries(t *testing.T) {
	srv, _ := newTestHub(t)
	cfg := &config.ClientConfig{
		Hub: srv.URL, ClientID: "c1", Token: "tok1", DataDir: t.TempDir(),
		Poll: config.PollConfig{RescanInterval: "10m", SettleDebounce: "200ms", FallbackInterval: "5m"},
	}
	index, err := LoadIndex(cfg.DataDir + "/index.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg, index)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	time.Sleep(500 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// Initial pushes must commit in bounded chunks: more files than one chunk
// must all reach the hub in a single SyncFolder pass.
func TestClientChunkedInitialPush(t *testing.T) {
	srv, _ := newTestHub(t)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	const n = pushChunk + 500
	for i := range n {
		p := filepath.Join(local, fmt.Sprintf("f%05d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("content-%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, old, old)
	}
	if err := c.SyncFolder(context.Background(), c.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	rows, err := c.http.Manifest(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != n {
		t.Fatalf("manifest rows = %d, want %d", len(rows), n)
	}
}

// An unreadable file (rootfs trees contain them) must be logged and skipped,
// not abort the whole folder pass.
func TestUnreadableFileSkipped(t *testing.T) {
	srv, _ := newTestHub(t)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	if err := os.WriteFile(filepath.Join(local, "ok.txt"), []byte("fine"), 0o644); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(local, "noperm.txt")
	if err := os.WriteFile(bad, []byte("secret"), 0o000); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	os.Chtimes(filepath.Join(local, "ok.txt"), old, old)
	os.Chtimes(bad, old, old)
	if err := c.SyncFolder(context.Background(), c.cfg.Sync[0]); err != nil {
		t.Fatalf("SyncFolder aborted on unreadable file: %v", err)
	}
	st := c.index.Folders["proj"]
	if _, ok := st.Files["ok.txt"]; !ok {
		t.Error("ok.txt missing from index")
	}
	if st.Files["noperm.txt"].Hash != "" {
		t.Error("unreadable file got indexed")
	}
	rows, err := c.http.Manifest(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Path != "proj/ok.txt" {
		t.Errorf("manifest = %v, want only ok.txt", rows)
	}
}

// Interleaved upload+commit: if the blob upload of a later chunk fails
// mid-tree, earlier chunks must already be committed on the hub.
func TestClientPushCommitsIncrementallyOnMidTreeFailure(t *testing.T) {
	h, _ := testHubHandler(t)
	puts := 0
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/blobs/") {
			puts++
			if puts > 1200 {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(wrapped)
	t.Cleanup(srv.Close)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	const n = 1500
	for i := range n {
		p := filepath.Join(local, fmt.Sprintf("f%05d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("content-%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, old, old)
	}
	if err := c.SyncFolder(context.Background(), c.cfg.Sync[0]); err == nil {
		t.Fatal("expected upload failure after 1200 blobs")
	}
	rows, err := c.http.Manifest(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1000 {
		t.Fatalf("manifest rows = %d, want first 1000 committed", len(rows))
	}
}

// Adds must be uploaded and committed WHILE the scan is still walking, so a
// huge initial push shows progress (and stays resumable) from the very start.
func TestScanStreamsAddsBeforeScanEnds(t *testing.T) {
	h, _ := testHubHandler(t)
	puts, syncs := 0, 0
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/blobs/"):
			puts++
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sync":
			syncs++
			if syncs > 1 { // let the phase-1 pull through; push commits fail
				http.Error(w, "nope", http.StatusInternalServerError)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(wrapped)
	t.Cleanup(srv.Close)
	c, local := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	const n = 2500
	for i := range n {
		p := filepath.Join(local, fmt.Sprintf("f%05d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("content-%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, old, old)
	}
	if err := c.SyncFolder(context.Background(), c.cfg.Sync[0]); err == nil {
		t.Fatal("expected sync failure")
	}
	// The failed first sync must have happened after only ONE uploaded chunk,
	// i.e. streaming: not after all 2500 blobs went up.
	if puts != pushChunk {
		t.Fatalf("blob puts before first sync failure = %d, want %d", puts, pushChunk)
	}
	if syncs != 2 { // phase-1 pull + the first streamed push chunk
		t.Fatalf("sync requests = %d, want 2", syncs)
	}
}

// A hub row whose blob vanished (hub data loss) must be skipped with a log,
// not abort the pull for every other file in the folder.
func TestPullSkipsMissingBlob(t *testing.T) {
	srv, e := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	for _, f := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(local1, f), []byte("content-"+f), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(filepath.Join(local1, f), old, old)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	rows, err := c1.http.Manifest(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Path == "proj/a.txt" {
			if err := e.Blobs.Delete(r.Hash); err != nil {
				t.Fatal(err)
			}
		}
	}
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatalf("pull aborted on missing blob: %v", err)
	}
	if _, err := os.Stat(filepath.Join(local2, "b.txt")); err != nil {
		t.Errorf("b.txt not pulled: %v", err)
	}
	if _, err := os.Stat(filepath.Join(local2, "a.txt")); !os.IsNotExist(err) {
		t.Errorf("a.txt should have been skipped, err = %v", err)
	}
}

// The rescan download phase must use a worker pool: one round-trip per file
// over a 200k-file cross-merge is hours of wall clock on a single lane.
func TestRescanDownloadsConcurrently(t *testing.T) {
	srv, _ := newTestHub(t)
	var cur, peak int32
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/blobs/") {
			n := atomic.AddInt32(&cur, 1)
			for {
				p := atomic.LoadInt32(&peak)
				if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond) // hold the lane open
			atomic.AddInt32(&cur, -1)
		}
		srv.Config.Handler.ServeHTTP(w, r)
	})
	inner := httptest.NewServer(wrapped)
	t.Cleanup(inner.Close)
	// Seed the hub with 40 files via a push from c1 (same engine server, so
	// inner only fronts the same hub; c2 pulls through the instrumented URL).
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	for i := range 40 {
		p := filepath.Join(local1, fmt.Sprintf("f%02d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("content-%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, old, old)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c2, local2 := setupClient(t, inner.URL, "c2", "tok2", "proj")
	if err := c2.rescanFolder(context.Background(), c2.cfg.Sync[0], c2.index.Folder("proj")); err != nil {
		t.Fatal(err)
	}
	if got, want := countFiles(t, local2), 40; got != want {
		t.Fatalf("c2 files = %d, want %d", got, want)
	}
	if peak < 2 {
		t.Fatalf("peak concurrent blob GETs = %d, want > 1 (rescan is still serial)", peak)
	}
}

func countFiles(t *testing.T, root string) int {
	t.Helper()
	n := 0
	filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasSuffix(p, ".json") {
			n++
		}
		return nil
	})
	return n
}

// Sync must preserve the sender's mtime on both delivery paths: ops pulled
// through SyncFolder and manifest downloads through rescanFolder. Without
// this, every machine stamps its own download time and time-based tooling
// (make, rsync, backups) sees inconsistent files.
func TestSyncPreservesFileMTime(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	x1 := filepath.Join(local1, "x.txt")
	if err := os.WriteFile(x1, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	mt := time.Now().Add(-time.Hour).Unix()
	os.Chtimes(x1, time.Unix(mt, 0), time.Unix(mt, 0))
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	// Ops path: c2 pulls the put.
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if got := mtimeOf(t, filepath.Join(local2, "x.txt")); got != mt {
		t.Errorf("c2 mtime = %d, want %d", got, mt)
	}
	// Manifest path: cA rescans from an empty index (cA is pre-registered
	// by testHubHandler; an unknown client would 401 before the rescan).
	c3, local3 := setupClient(t, srv.URL, "cA", "tokA", "proj")
	if err := c3.rescanFolder(context.Background(), c3.cfg.Sync[0], c3.index.Folder("proj")); err != nil {
		t.Fatal(err)
	}
	if got := mtimeOf(t, filepath.Join(local3, "x.txt")); got != mt {
		t.Errorf("c3 mtime = %d, want %d", got, mt)
	}
}

// Permission bits must survive sync too: a 0755 script pushed from one
// machine must stay executable on the others (mode rides in every FileOp;
// the receiver applies it with Chmod on both delivery paths).
func TestSyncPreservesExecBit(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	x1 := filepath.Join(local1, "run.sh")
	if err := os.WriteFile(x1, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(x1, 0o755); err != nil {
		t.Fatal(err)
	}
	mt := time.Now().Add(-time.Hour).Unix()
	os.Chtimes(x1, time.Unix(mt, 0), time.Unix(mt, 0))
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	// Ops path: c2 pulls the put.
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, filepath.Join(local2, "run.sh")); got != 0o755 {
		t.Errorf("c2 mode = %o, want 755", got)
	}
	// Manifest path: cA rescans from an empty index.
	c3, local3 := setupClient(t, srv.URL, "cA", "tokA", "proj")
	if err := c3.rescanFolder(context.Background(), c3.cfg.Sync[0], c3.index.Folder("proj")); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, filepath.Join(local3, "run.sh")); got != 0o755 {
		t.Errorf("c3 mode = %o, want 755", got)
	}
}

// chmod-only edits must propagate like content edits: the scanner notices a
// mode change even when size+mtime are unchanged, pushes a mode-only mod,
// and receivers apply it in place (same hash — no re-download).
func TestSyncPropagatesChmod(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	x1 := filepath.Join(local1, "tool.sh")
	if err := os.WriteFile(x1, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mt := time.Now().Add(-time.Hour).Unix()
	os.Chtimes(x1, time.Unix(mt, 0), time.Unix(mt, 0))
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, filepath.Join(local2, "tool.sh")); got != 0o644 {
		t.Fatalf("c2 initial mode = %o, want 644", got)
	}
	// chmod on c1: same content, new mode → mode-only mod.
	if err := os.Chmod(x1, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, filepath.Join(local2, "tool.sh")); got != 0o755 {
		t.Errorf("c2 mode = %o, want 755", got)
	}
	// chmod on c2 propagates back the same way.
	if err := os.Chmod(filepath.Join(local2, "tool.sh"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, filepath.Join(local1, "tool.sh")); got != 0o750 {
		t.Errorf("c1 mode = %o, want 750", got)
	}
}

// A receiver whose on-disk mode drifted from the manifest (file landed
// before mode apply, index seeded the drifted mode) is reconciled on the
// next rescan without re-downloading — but an unpushed local chmod survives.
func TestRescanReconcilesModeDrift(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	x1 := filepath.Join(local1, "tool.sh")
	if err := os.WriteFile(x1, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(x1, 0o755); err != nil {
		t.Fatal(err)
	}
	mt := time.Now().Add(-time.Hour).Unix()
	os.Chtimes(x1, time.Unix(mt, 0), time.Unix(mt, 0))
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	x2 := filepath.Join(local2, "tool.sh")
	// Simulate pre-fix drift: the disk lost its mode and the index seeded it.
	if err := os.Chmod(x2, 0o644); err != nil {
		t.Fatal(err)
	}
	st := c2.index.Folder("proj")
	e := st.Files["tool.sh"]
	e.Mode = 0o644
	st.Files["tool.sh"] = e
	if err := c2.rescanFolder(context.Background(), c2.cfg.Sync[0], st); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, x2); got != 0o755 {
		t.Errorf("mode after rescan = %o, want 755", got)
	}
	// An unpushed local chmod must survive the rescan (the scanner pushes it).
	if err := os.Chmod(x2, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := c2.rescanFolder(context.Background(), c2.cfg.Sync[0], st); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, x2); got != 0o700 {
		t.Errorf("local chmod reverted: mode = %o, want 700", got)
	}
}

func modeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	info, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat %s: %v", p, err)
	}
	return info.Mode().Perm()
}

func mtimeOf(t *testing.T, p string) int64 {
	t.Helper()
	info, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat %s: %v", p, err)
	}
	return info.ModTime().Unix()
}

// A rescan tombstone must not destroy an unpushed local edit. The pull path
// guards this (applyOneOp skips dels for locally-modified files); rescanFolder
// must too, or a rescan racing another client's delete loses the edit.
func TestRescanKeepsUnpushedEditAgainstTombstone(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	x1 := filepath.Join(local1, "x.txt")
	if err := os.WriteFile(x1, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Backdate so the in-progress guard doesn't skip the file on the first
	// scan (same trick the other rescan tests use).
	old := time.Now().Add(-time.Hour)
	os.Chtimes(x1, old, old)
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	if err := c2.SyncFolder(context.Background(), c2.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	// c2 edits the file without pushing; c1 deletes its copy, so the next
	// sync pushes a del that the hub accepts (head hash still matches).
	x2 := filepath.Join(local2, "x.txt")
	if err := os.WriteFile(x2, []byte("hello-edit"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(x1); err != nil {
		t.Fatal(err)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	if err := c2.rescanFolder(context.Background(), c2.cfg.Sync[0], c2.index.Folder("proj")); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(x2)
	if err != nil {
		t.Fatalf("rescan tombstone destroyed the unpushed edit: %v", err)
	}
	if string(got) != "hello-edit" {
		t.Errorf("c2 file = %q, want %q", got, "hello-edit")
	}
}

// An unwritable local path (root-owned build trees) must not abort a rescan:
// skip that file like the unreadable/hub-gone cases and keep the rest.
func TestRescanSkipsUnwritableLocalPaths(t *testing.T) {
	srv, _ := newTestHub(t)
	c1, local1 := setupClient(t, srv.URL, "c1", "tok1", "proj")
	old := time.Now().Add(-time.Hour)
	for _, p := range []string{"f1.txt", "sub/f2.txt"} {
		full := filepath.Join(local1, filepath.FromSlash(p))
		os.MkdirAll(filepath.Dir(full), 0o755)
		if err := os.WriteFile(full, []byte("x-"+p), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(full, old, old)
	}
	if err := c1.SyncFolder(context.Background(), c1.cfg.Sync[0]); err != nil {
		t.Fatal(err)
	}
	c2, local2 := setupClient(t, srv.URL, "c2", "tok2", "proj")
	os.MkdirAll(filepath.Join(local2, "sub"), 0o555) // read-only dir
	defer os.Chmod(filepath.Join(local2, "sub"), 0o755)
	if err := c2.rescanFolder(context.Background(), c2.cfg.Sync[0], c2.index.Folder("proj")); err != nil {
		t.Fatalf("rescan aborted on unwritable path: %v", err)
	}
	if _, err := os.Stat(filepath.Join(local2, "f1.txt")); err != nil {
		t.Fatalf("writable file not downloaded: %v", err)
	}
}
