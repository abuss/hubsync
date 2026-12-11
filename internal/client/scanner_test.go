package client

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"hubsync/internal/protocol"
)

// backdate moves a file's mtime into the past so the in-progress guard
// (files modified within the last 1s are skipped) doesn't hide it.
func backdate(t *testing.T, paths ...string) {
	t.Helper()
	old := time.Now().Add(-10 * time.Second)
	for _, p := range paths {
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
}

func write(t *testing.T, root, rel, content string) string {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func sha(c string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(c)))
}

func TestScanNewFiles(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a.txt", "aaa")
	write(t, root, "sub/b.txt", "bbb")
	backdate(t, filepath.Join(root, "a.txt"), filepath.Join(root, "sub", "b.txt"))
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	adds, mods, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds) != 2 || len(mods) != 0 || len(dels) != 0 {
		t.Fatalf("adds=%d mods=%d dels=%d, want 2/0/0", len(adds), len(mods), len(dels))
	}
	byPath := map[string]string{}
	for _, a := range adds {
		byPath[a.Path] = a.Hash
	}
	if byPath["a.txt"] != sha("aaa") || byPath["sub/b.txt"] != sha("bbb") {
		t.Errorf("hashes = %v", byPath)
	}
	if len(st.Files) != 2 || st.Files["a.txt"].Hash != sha("aaa") {
		t.Errorf("index not updated: %+v", st.Files)
	}
}

func TestScanUnchangedNoOps(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a.txt", "aaa")
	backdate(t, filepath.Join(root, "a.txt"))
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	if _, _, _, err := sc.Scan(root, st); err != nil {
		t.Fatal(err)
	}
	adds, mods, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds)+len(mods)+len(dels) != 0 {
		t.Errorf("second scan produced ops: adds=%d mods=%d dels=%d", len(adds), len(mods), len(dels))
	}
}

func TestScanModified(t *testing.T) {
	root := t.TempDir()
	p := write(t, root, "a.txt", "version-1")
	backdate(t, p)
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	if _, _, _, err := sc.Scan(root, st); err != nil {
		t.Fatal(err)
	}
	write(t, root, "a.txt", "version-2") // same size, different content
	old := time.Now().Add(-30 * time.Second)
	if err := os.Chtimes(p, old, old); err != nil { // distinct mtime from first scan
		t.Fatal(err)
	}
	adds, mods, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds) != 0 || len(dels) != 0 || len(mods) != 1 {
		t.Fatalf("adds=%d mods=%d dels=%d, want 0/1/0", len(adds), len(mods), len(dels))
	}
	if mods[0].BaseHash != sha("version-1") || mods[0].Hash != sha("version-2") {
		t.Errorf("mod = %+v", mods[0])
	}
}

func TestScanDeleted(t *testing.T) {
	root := t.TempDir()
	p := write(t, root, "a.txt", "aaa")
	backdate(t, p)
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	if _, _, _, err := sc.Scan(root, st); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	adds, mods, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds)+len(mods) != 0 || len(dels) != 1 {
		t.Fatalf("adds=%d mods=%d dels=%d, want 0/0/1", len(adds), len(mods), len(dels))
	}
	if dels[0].Path != "a.txt" || dels[0].ExpectedHash != sha("aaa") {
		t.Errorf("del = %+v", dels[0])
	}
	if len(st.Files) != 0 {
		t.Errorf("index should be empty after delete: %+v", st.Files)
	}
}

func TestScanExcludes(t *testing.T) {
	root := t.TempDir()
	write(t, root, "keep.txt", "keep")
	write(t, root, "debug.log", "logs")
	write(t, root, "build/out.bin", "binary")
	backdate(t,
		filepath.Join(root, "keep.txt"),
		filepath.Join(root, "debug.log"),
		filepath.Join(root, "build", "out.bin"))
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{Ex: NewExclude([]string{"*.log", "build/"})}
	adds, _, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds) != 1 || adds[0].Path != "keep.txt" {
		t.Errorf("adds = %+v, want only keep.txt", adds)
	}
	if len(dels) != 0 {
		t.Errorf("dels = %+v, want none", dels)
	}
	if _, ok := st.Files["debug.log"]; ok {
		t.Error("excluded file entered the index")
	}
}

func TestScanInProgressSkip(t *testing.T) {
	root := t.TempDir()
	p := write(t, root, "hot.txt", "fresh") // mtime = now → in progress
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	adds, _, _, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds) != 0 {
		t.Errorf("fresh file should be skipped, adds = %+v", adds)
	}
	backdate(t, p)
	adds, _, _, err = sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds) != 1 {
		t.Errorf("backdated file should be detected, adds = %+v", adds)
	}
}

func TestScanTempSuffixesSkipped(t *testing.T) {
	root := t.TempDir()
	names := []string{"a.tmp", "b.part", "c.swp", "d~"}
	for _, n := range names {
		write(t, root, n, "x")
	}
	backdate(t, filepath.Join(root, names[0]), filepath.Join(root, names[1]),
		filepath.Join(root, names[2]), filepath.Join(root, names[3]))
	st := &FolderState{Files: map[string]FileEntry{}}
	sc := &Scanner{}
	adds, mods, dels, err := sc.Scan(root, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(adds)+len(mods)+len(dels) != 0 {
		t.Errorf("temp-suffixed files produced ops: %d/%d/%d", len(adds), len(mods), len(dels))
	}
}

// OnAddChunk must fire during the walk with full batches; only the
// unflushed remainder is returned.
func TestScannerAddChunkCallback(t *testing.T) {
	root := t.TempDir()
	old := time.Now().Add(-time.Hour)
	for i := range pushChunk + 3 {
		p := filepath.Join(root, fmt.Sprintf("f%05d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("c%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, old, old)
	}
	var sc Scanner
	flushed := 0
	sc.OnAddChunk = func(chunk []protocol.FileOp) error {
		if len(chunk) != pushChunk {
			t.Errorf("callback chunk = %d, want %d", len(chunk), pushChunk)
		}
		flushed += len(chunk)
		return nil
	}
	adds, _, _, err := sc.Scan(root, &FolderState{})
	if err != nil {
		t.Fatal(err)
	}
	if flushed != pushChunk {
		t.Fatalf("flushed during walk = %d, want %d", flushed, pushChunk)
	}
	if len(adds) != 3 {
		t.Fatalf("returned adds = %d, want remainder 3", len(adds))
	}
}
