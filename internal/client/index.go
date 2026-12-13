package client

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// FileEntry is one file's state in the client index. MTime is unix seconds.
type FileEntry struct {
	Size  int64  `json:"size"`
	MTime int64  `json:"mtime"`
	Mode  uint32 `json:"mode,omitempty"` // permission bits last known; 0 = unknown (index predates mode tracking)
	Hash  string `json:"hash"`
}

// FolderState is the client's view of one synced folder.
type FolderState struct {
	Cursor int64                `json:"cursor"`
	Files  map[string]FileEntry `json:"files"`
}

// Index is the single atomic state file per client (spec §6): folder cursors
// plus path→{size,mtime,hash} entries.
type Index struct {
	Folders map[string]*FolderState `json:"folders"`
}

// LoadIndex reads the index. A missing or corrupt file recovers as an empty
// index with no error — the client must never crash on bad state; it rebuilds
// by rescanning (Review Focus #2).
func LoadIndex(path string) (*Index, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &Index{Folders: map[string]*FolderState{}}, nil
		}
		return nil, err
	}
	ix := &Index{}
	if err := json.Unmarshal(data, ix); err != nil {
		return &Index{Folders: map[string]*FolderState{}}, nil
	}
	if ix.Folders == nil {
		ix.Folders = map[string]*FolderState{}
	}
	return ix, nil
}

// Save marshals the index and replaces path atomically: tmp → fsync → rename.
func (ix *Index) Save(path string) error {
	data, err := json.MarshalIndent(ix, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// Folder returns the state for name, creating it on demand.
func (ix *Index) Folder(name string) *FolderState {
	if ix.Folders == nil {
		ix.Folders = map[string]*FolderState{}
	}
	st := ix.Folders[name]
	if st == nil {
		st = &FolderState{Files: map[string]FileEntry{}}
		ix.Folders[name] = st
	}
	if st.Files == nil {
		st.Files = map[string]FileEntry{}
	}
	return st
}
