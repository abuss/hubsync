package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "index.json")
	ix := &Index{Folders: map[string]*FolderState{
		"proj": {
			Cursor: 42,
			Files: map[string]FileEntry{
				"a.txt": {Size: 10, MTime: 1733788800, Hash: "sha256:aa"},
				"b.txt": {Size: 20, MTime: 1733788801, Hash: "sha256:bb"},
			},
		},
	}}
	if err := ix.Save(p); err != nil {
		t.Fatal(err)
	}
	got, err := LoadIndex(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Folders) != 1 {
		t.Fatalf("folders = %+v", got.Folders)
	}
	st := got.Folders["proj"]
	if st == nil || st.Cursor != 42 || len(st.Files) != 2 {
		t.Fatalf("folder state = %+v", st)
	}
	if st.Files["a.txt"].Hash != "sha256:aa" || st.Files["a.txt"].Size != 10 || st.Files["a.txt"].MTime != 1733788800 {
		t.Errorf("a.txt entry = %+v", st.Files["a.txt"])
	}
}

func TestLoadMissing(t *testing.T) {
	ix, err := LoadIndex(filepath.Join(t.TempDir(), "nope", "index.json"))
	if err != nil {
		t.Fatalf("LoadIndex(missing) = %v, want nil error", err)
	}
	if len(ix.Folders) != 0 {
		t.Errorf("folders = %+v, want empty", ix.Folders)
	}
}

func TestLoadCorrupt(t *testing.T) {
	p := filepath.Join(t.TempDir(), "index.json")
	if err := os.WriteFile(p, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	ix, err := LoadIndex(p)
	if err != nil {
		t.Fatalf("LoadIndex(corrupt) = %v, want nil error (recover, never crash)", err)
	}
	if len(ix.Folders) != 0 {
		t.Errorf("folders = %+v, want empty after recovery", ix.Folders)
	}
}

func TestSaveAtomic(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "index.json")
	ix := &Index{Folders: map[string]*FolderState{}}
	if err := ix.Save(p); err != nil {
		t.Fatal(err)
	}
	if err := ix.Save(p); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("leftover temp file %s", e.Name())
		}
	}
	if _, err := os.Stat(p); err != nil {
		t.Errorf("index file missing: %v", err)
	}
}

func TestFolderCreatesOnDemand(t *testing.T) {
	ix := &Index{}
	st := ix.Folder("new")
	if st == nil || st.Files == nil {
		t.Fatalf("Folder() = %+v", st)
	}
	st.Cursor = 7
	if ix.Folders["new"] == nil || ix.Folders["new"].Cursor != 7 {
		t.Error("Folder() did not register in Folders map")
	}
	if ix.Folder("new") != st {
		t.Error("Folder() should return the same state on second call")
	}
}
