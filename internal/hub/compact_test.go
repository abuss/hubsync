package hub

import (
	"testing"

	"hubsync/internal/protocol"
)

func changeCount(t *testing.T, e *Engine) int {
	t.Helper()
	var n int
	if err := e.DB.QueryRow(`SELECT COUNT(*) FROM changes`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func pathCount(t *testing.T, e *Engine, path string) int {
	t.Helper()
	var n int
	if err := e.DB.QueryRow(`SELECT COUNT(*) FROM changes WHERE path=?`, path).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCompactCollapsesSuperseded(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "same")
	for i := 0; i < 5; i++ {
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "c1", Folder: "proj",
			Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 4}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	report, err := e.Compact(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if report.DeletedChanges != 4 {
		t.Errorf("DeletedChanges = %d, want 4", report.DeletedChanges)
	}
	if n := pathCount(t, e, "proj/a.txt"); n != 1 {
		t.Errorf("rows for path = %d, want 1 (latest kept)", n)
	}
	head, ok := headOf(t, e, "proj/a.txt")
	if !ok || head.Hash != h || head.Deleted {
		t.Errorf("head broken after compaction: %+v", head)
	}
}

func TestCompactBlobGC(t *testing.T) {
	e := newTestEngine(t)
	h1 := putBlob(t, e, "version-1")
	h2 := putBlob(t, e, "version-2")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h1, Size: 9}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Mods: []protocol.FileOp{{Path: "a.txt", Hash: h2, Size: 9, BaseHash: h1}},
	}); err != nil {
		t.Fatal(err)
	}
	report, err := e.Compact(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if report.DeletedBlobs != 1 {
		t.Errorf("DeletedBlobs = %d, want 1", report.DeletedBlobs)
	}
	if e.Blobs.Has(h1) {
		t.Error("orphaned v1 blob still present")
	}
	if !e.Blobs.Has(h2) {
		t.Error("live v2 blob missing")
	}
}

func TestCompactKeepsRecentSuperseded(t *testing.T) {
	e := newTestEngine(t)
	h := putBlob(t, e, "fresh")
	for i := 0; i < 5; i++ {
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "c1", Folder: "proj",
			Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 5}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	report, err := e.Compact(1, 30)
	if err != nil {
		t.Fatal(err)
	}
	if report.DeletedChanges != 0 {
		t.Errorf("DeletedChanges = %d, want 0 within retention", report.DeletedChanges)
	}
	if n := changeCount(t, e); n != 5 {
		t.Errorf("changes = %d, want all 5 kept", n)
	}
}

func TestStaleCursorRescanRequired(t *testing.T) {
	e := newTestEngine(t)
	h1 := putBlob(t, e, "old")
	h2 := putBlob(t, e, "new")
	for _, h := range []string{h1, h2} {
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "c1", Folder: "proj",
			Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 3}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.Compact(1, 0); err != nil {
		t.Fatal(err)
	}
	// seq 1 was compacted away; a client parked at seq 1 must rescan.
	_, _, rescan, err := e.OpsSince("proj", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !rescan {
		t.Error("rescanRequired = false for cursor compacted past")
	}
}

func TestMaybeCompactThreshold(t *testing.T) {
	e := newTestEngine(t)
	e.Compaction = CompactConfig{ThresholdRows: 4, RetentionDays: 0}
	h := putBlob(t, e, "storm")
	for i := 1; i <= 5; i++ {
		if _, err := e.ApplySync(protocol.SyncRequest{
			ClientID: "c1", Folder: "proj",
			Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 5}},
		}); err != nil {
			t.Fatal(err)
		}
		want := i
		if i == 5 {
			want = 1 // 5 > 4 threshold → MaybeCompact collapsed the log
		}
		if n := changeCount(t, e); n != want {
			t.Errorf("after sync %d: changes = %d, want %d", i, n, want)
		}
	}
}
