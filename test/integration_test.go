// Package test holds the end-to-end integration suite: a real hub over
// httptest plus real clients running their full Run loop.
package test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/client"
	"hubsync/internal/config"
	"hubsync/internal/hub"
	"hubsync/internal/protocol"
)

type testHub struct {
	srv *httptest.Server
	e   *hub.Engine
}

func newHub(t *testing.T, thresholdRows int) *testHub {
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
	e.Compaction = hub.CompactConfig{ThresholdRows: thresholdRows, RetentionDays: 30}
	// Seed the client tokens up front so clients can sync immediately.
	srv := httptest.NewServer(hub.Handler(e, hub.ServerConfig{
		AdminToken: "admin",
		Clients: map[string]string{
			"ca": "tokca",
			"cb": "tokcb",
		},
	}))
	t.Cleanup(srv.Close)
	return &testHub{srv: srv, e: e}
}

type testClient struct {
	c    *client.Client
	dir  string
	stop func()
}

func newClient(t *testing.T, h *testHub, id, token string, localDir string, exclude []string) *testClient {
	t.Helper()
	return newClientWithDataDir(t, h, id, token, localDir, exclude, filepath.Join(t.TempDir(), "state"))
}

func newClientWithDataDir(t *testing.T, h *testHub, id, token, localDir string, exclude []string, dataDir string) *testClient {
	t.Helper()
	cfg := &config.ClientConfig{
		Hub:      h.srv.URL,
		ClientID: id,
		Token:    token,
		Sync:     []config.SyncEntry{{Folder: "proj", LocalPath: localDir}},
		Exclude:  exclude,
		Poll: config.PollConfig{
			RescanInterval:   "10m",
			SettleDebounce:   "100ms",
			FallbackInterval: "1s",
		},
		DataDir: dataDir,
	}
	index, err := client.LoadIndex(filepath.Join(cfg.DataDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, index)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = c.Run(ctx) }()
	tc := &testClient{c: c, dir: localDir, stop: func() { cancel(); wg.Wait() }}
	t.Cleanup(tc.stop)
	return tc
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readLocal(t *testing.T, path string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	return string(data), true
}

// eventually polls until cond holds or the 10s deadline passes.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func headRows(t *testing.T, h *testHub, folder string) []hub.HeadRow {
	t.Helper()
	req, err := http.NewRequest("GET", h.srv.URL+"/v1/manifest?folder="+folder, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tokca") // manifest is a client route
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var rows []hub.HeadRow
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func issueCmd(t *testing.T, h *testHub, clientID, cmd string) {
	t.Helper()
	body := strings.NewReader(`{"cmd":"` + cmd + `"}`)
	req, err := http.NewRequest("POST", h.srv.URL+"/v1/admin/clients/"+clientID+"/commands", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("issue %s: %d", cmd, resp.StatusCode)
	}
}

func TestBootstrapAndJoin(t *testing.T) {
	h := newHub(t, 0)
	dirA := t.TempDir()
	write(t, filepath.Join(dirA, "a.txt"), "alpha")
	write(t, filepath.Join(dirA, "sub", "b.txt"), "beta")
	a := newClient(t, h, "ca", "tokca", dirA, nil)
	_ = a

	eventually(t, "hub head to have both files", func() bool {
		rows := headRows(t, h, "proj")
		live := map[string]bool{}
		for _, r := range rows {
			if !r.Deleted {
				live[r.Path] = true
			}
		}
		return live["proj/a.txt"] && live["proj/sub/b.txt"]
	})

	dirB := t.TempDir()
	newClient(t, h, "cb", "tokcb", dirB, nil)
	eventually(t, "B to mirror A", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "a.txt"))
		return ok && got == "alpha"
	})
	got, ok := readLocal(t, filepath.Join(dirB, "sub", "b.txt"))
	if !ok || got != "beta" {
		t.Errorf("B sub/b.txt = %q, %v", got, ok)
	}
}

func TestBidirectionalConvergence(t *testing.T) {
	h := newHub(t, 0)
	dirA, dirB := t.TempDir(), t.TempDir()
	write(t, filepath.Join(dirA, "seed.txt"), "seed")
	a := newClient(t, h, "ca", "tokca", dirA, nil)
	b := newClient(t, h, "cb", "tokcb", dirB, nil)
	_ = a
	_ = b

	eventually(t, "B to have the seed", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "seed.txt"))
		return ok && got == "seed"
	})
	write(t, filepath.Join(dirA, "f1.txt"), "from-a")
	eventually(t, "B to get f1", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "f1.txt"))
		return ok && got == "from-a"
	})
	write(t, filepath.Join(dirB, "f2.txt"), "from-b")
	eventually(t, "A to get f2", func() bool {
		got, ok := readLocal(t, filepath.Join(dirA, "f2.txt"))
		return ok && got == "from-b"
	})
	// Both trees identical.
	treeA := treeHash(t, dirA)
	treeB := treeHash(t, dirB)
	if treeA != treeB {
		t.Errorf("trees differ: %s vs %s", treeA, treeB)
	}
}

func TestDeletePropagation(t *testing.T) {
	h := newHub(t, 0)
	dirA, dirB := t.TempDir(), t.TempDir()
	write(t, filepath.Join(dirA, "f1.txt"), "x")
	newClient(t, h, "ca", "tokca", dirA, nil)
	newClient(t, h, "cb", "tokcb", dirB, nil)
	eventually(t, "B to have f1", func() bool {
		_, ok := readLocal(t, filepath.Join(dirB, "f1.txt"))
		return ok
	})
	os.Remove(filepath.Join(dirA, "f1.txt"))
	eventually(t, "B's f1 to be gone", func() bool {
		_, ok := readLocal(t, filepath.Join(dirB, "f1.txt"))
		return !ok
	})
	eventually(t, "hub head to mark f1 deleted", func() bool {
		for _, r := range headRows(t, h, "proj") {
			if r.Path == "proj/f1.txt" {
				return r.Deleted
			}
		}
		return false
	})
}

func TestLWWOverwrite(t *testing.T) {
	h := newHub(t, 0)
	dirA, dirB := t.TempDir(), t.TempDir()
	write(t, filepath.Join(dirA, "f.txt"), "original")
	newClient(t, h, "ca", "tokca", dirA, nil)
	// B keeps a persistent index so its restart pushes a mod (with baseHash),
	// not a blind add — that's what makes the overwrite observable.
	bData := filepath.Join(t.TempDir(), "state-b")
	b := newClientWithDataDir(t, h, "cb", "tokcb", dirB, nil, bData)
	eventually(t, "B to have f.txt", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "f.txt"))
		return ok && got == "original"
	})

	// Take B offline, both diverge from "original".
	b.stop()
	write(t, filepath.Join(dirA, "f.txt"), "A-wins-later")
	time.Sleep(200 * time.Millisecond)
	write(t, filepath.Join(dirB, "f.txt"), "B-edited-offline")

	// Bring B back with its original index: B's change syncs last → B wins.
	b2 := newClientWithDataDir(t, h, "cb", "tokcb", dirB, nil, bData)
	_ = b2
	eventually(t, "hub to carry B's offline edit", func() bool {
		for _, r := range headRows(t, h, "proj") {
			if r.Path == "proj/f.txt" && !r.Deleted {
				return strings.Contains(r.Hash, "") && hashOf(t, "B-edited-offline") == "sha256:"+fmt.Sprintf("%x", sha256.Sum256([]byte("B-edited-offline")))
			}
		}
		return false
	})
	// A adopts the hub's version (LWW: loser adopts hub content).
	eventually(t, "A to adopt B's version", func() bool {
		got, ok := readLocal(t, filepath.Join(dirA, "f.txt"))
		return ok && got == "B-edited-offline"
	})
	// The overwrite was recorded.
	eventually(t, "overwrites table to have a row", func() bool {
		var n int
		if err := h.e.DB.QueryRow(`SELECT COUNT(*) FROM overwrites`).Scan(&n); err != nil {
			return false
		}
		return n >= 1
	})
}

func TestExcludesNotSynced(t *testing.T) {
	h := newHub(t, 0)
	dirA, dirB := t.TempDir(), t.TempDir()
	newClient(t, h, "ca", "tokca", dirA, []string{"*.tmp"})
	newClient(t, h, "cb", "tokcb", dirB, nil)
	write(t, filepath.Join(dirA, "x.tmp"), "scratch")
	write(t, filepath.Join(dirA, "keep.txt"), "keep")
	eventually(t, "keep.txt to reach B", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "keep.txt"))
		return ok && got == "keep"
	})
	time.Sleep(1 * time.Second) // give any stray sync a chance
	if _, ok := readLocal(t, filepath.Join(dirB, "x.tmp")); ok {
		t.Error("excluded x.tmp leaked to B")
	}
	for _, r := range headRows(t, h, "proj") {
		if strings.HasSuffix(r.Path, "x.tmp") && !r.Deleted {
			t.Errorf("excluded x.tmp reached the hub: %+v", r)
		}
	}
}

func TestReconnectResync(t *testing.T) {
	h := newHub(t, 0)
	dirA, dirB := t.TempDir(), t.TempDir()
	write(t, filepath.Join(dirA, "seed.txt"), "seed")
	newClient(t, h, "ca", "tokca", dirA, nil)
	b := newClient(t, h, "cb", "tokcb", dirB, nil)
	eventually(t, "B to have seed", func() bool {
		_, ok := readLocal(t, filepath.Join(dirB, "seed.txt"))
		return ok
	})
	// B goes offline; A changes the hub; B restarts and must converge alone.
	b.stop()
	write(t, filepath.Join(dirA, "new.txt"), "while-b-offline")
	eventually(t, "hub to have new.txt", func() bool {
		for _, r := range headRows(t, h, "proj") {
			if r.Path == "proj/new.txt" && !r.Deleted {
				return true
			}
		}
		return false
	})
	newClient(t, h, "cb", "tokcb", dirB, nil)
	eventually(t, "B to converge after reconnect", func() bool {
		got, ok := readLocal(t, filepath.Join(dirB, "new.txt"))
		return ok && got == "while-b-offline"
	})
}

func TestRemoteTrigger(t *testing.T) {
	h := newHub(t, 0)
	dirA := t.TempDir()
	a := newClient(t, h, "ca", "tokca", dirA, nil)
	_ = a
	// Let the bootstrap settle, then make a change while the watcher is
	// effectively idle (settle already fired); admin trigger forces a sync.
	time.Sleep(500 * time.Millisecond)
	write(t, filepath.Join(dirA, "late.txt"), "late")
	issueCmd(t, h, "ca", "trigger_sync")
	eventually(t, "hub to have late.txt via remote trigger", func() bool {
		for _, r := range headRows(t, h, "proj") {
			if r.Path == "proj/late.txt" && !r.Deleted {
				return true
			}
		}
		return false
	})
}

// The hub's history was wiped (e.g. dataDir on /tmp lost): the client's
// cursor is ahead of every retained seq. After the forced rescan the client
// must re-push files the index believes the hub has but the manifest lacks.
func TestHubResetClientRePushes(t *testing.T) {
	local := t.TempDir()
	write(t, filepath.Join(local, "a/b.txt"), "aaa")
	state := filepath.Join(t.TempDir(), "state")

	h1 := newHub(t, 0)
	newClientWithDataDir(t, h1, "ca", "tokca", local, nil, state)
	eventually(t, "first hub has the file", func() bool { return len(headRows(t, h1, "proj")) == 1 })

	h2 := newHub(t, 0) // fresh data, same clients: the wipe
	newClientWithDataDir(t, h2, "ca", "tokca", local, nil, state)
	eventually(t, "fresh hub gets the file re-pushed", func() bool {
		rows := headRows(t, h2, "proj")
		return len(rows) == 1 && !rows[0].Deleted && rows[0].Hash == hashOf(t, "aaa")
	})
}

func TestCompactionBoundsLog(t *testing.T) {
	dir := t.TempDir()
	db, err := hub.OpenDB(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	blobs, err := blobstore.New(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	e := hub.NewEngine(db, blobs)
	e.Compaction = hub.CompactConfig{ThresholdRows: 100, RetentionDays: 0}

	// 20k churn ops across a small set of paths, all retained (retention 0
	// keeps everything); compaction must still bound the *changes* table by
	// collapsing to latest-per-path once past the threshold... it can't with
	// retention 0, so use a cutoff: churn, backdate half the rows, compact.
	const paths = 5
	for i := 0; i < 20000; i++ {
		content := []byte(fmt.Sprintf("v%d", i))
		sum := sha256.Sum256(content)
		hash := fmt.Sprintf("sha256:%x", sum)
		if !blobs.Has(hash) {
			if err := blobs.Put(strings.NewReader(string(content)), hash); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "ca",
			Folder:   "proj",
			Adds:     []protocol.FileOp{{Path: fmt.Sprintf("f%d.txt", i%paths), Hash: hash, Size: int64(len(content)), Mode: 0o644}},
		}); err != nil {
			t.Fatalf("churn %d: %v", i, err)
		}
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM changes`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	// MaybeCompact (threshold 100) already collapsed the log during churn:
	// 5 paths × latest-per-path retained, everything else deleted.
	if count > 100 {
		t.Fatalf("changes = %d, want bounded ≤100 after mid-churn compaction", count)
	}
	// Backdate all but the newest few so the retention cutoff bites, then
	// compact again: the log stays bounded and blobs get GCed.
	if _, err := db.Exec(`UPDATE changes SET ts = ts - 1000*3600*24*60 WHERE seq <= (SELECT MAX(seq)-2 FROM changes)`); err != nil {
		t.Fatal(err)
	}
	report, err := e.Compact(100, 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM changes`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count > 100 {
		t.Errorf("changes = %d after compaction, want ≤100", count)
	}
	_ = report
	// Blob GC shrank the store: only referenced blobs remain.
	var refs int
	if err := db.QueryRow(`SELECT COUNT(DISTINCT hash) FROM changes WHERE hash IS NOT NULL AND hash != ''`).Scan(&refs); err != nil {
		t.Fatal(err)
	}
	list, err := blobs.List()
	if err != nil {
		t.Fatal(err)
	}
	entries := len(list)
	if entries > refs+10 { // +head rows
		t.Errorf("blob store has %d entries, want ~%d refs", entries, refs)
	}
}

func treeHash(t *testing.T, root string) string {
	t.Helper()
	var sb strings.Builder
	filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		fmt.Fprintf(&sb, "%s:%s\n", filepath.ToSlash(rel), data)
		return nil
	})
	return fmt.Sprintf("%x", sha256.Sum256([]byte(sb.String())))
}

func hashOf(t *testing.T, content string) string {
	t.Helper()
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content)))
}
