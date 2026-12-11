// Package blobstore is a content-addressed store for full file copies,
// sharded by the first two hex chars of the sha256 hash.
package blobstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type Store struct {
	dir string
}

// New creates the store directory tree and returns the store.
func New(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

// Path returns the filesystem path of a blob.
func (s *Store) Path(hash string) string {
	if !strings.HasPrefix(hash, "sha256:") {
		return ""
	}
	h := strings.TrimPrefix(hash, "sha256:")
	return filepath.Join(s.dir, h[0:2], h)
}

// Has reports whether the blob exists.
func (s *Store) Has(hash string) bool {
	p := s.Path(hash)
	if p == "" {
		return false
	}
	_, err := os.Stat(p)
	return err == nil
}

// Put streams r into the store, verifying its sha256 matches hash.
// Writes atomically: temp file → fsync → rename. On mismatch or error no
// blob file is left behind.
func (s *Store) Put(r io.Reader, hash string) error {
	p := s.Path(hash)
	if p == "" {
		return fmt.Errorf("blobstore: invalid hash %q", hash)
	}
	if s.Has(hash) {
		return nil // idempotent
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return err
	}
	defer func() { tmp.Close(); os.Remove(tmp.Name()) }()

	h := sha256.New()
	if _, err := io.Copy(tmp, io.TeeReader(r, h)); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); "sha256:"+got != hash {
		return fmt.Errorf("blobstore: hash mismatch: got sha256:%s, want %s", got, hash)
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), p)
}

// Get opens a blob for reading. Returns os.ErrNotExist if missing.
func (s *Store) Get(hash string) (io.ReadCloser, error) {
	p := s.Path(hash)
	if p == "" {
		return nil, os.ErrNotExist
	}
	return os.Open(p)
}

// Delete removes a blob. Deleting a missing blob is not an error.
func (s *Store) Delete(hash string) error {
	p := s.Path(hash)
	if p == "" {
		return nil
	}
	err := os.Remove(p)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// List returns the full hashes of all blobs currently in the store.
func (s *Store) List() ([]string, error) {
	shards, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, sh := range shards {
		if !sh.IsDir() {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(s.dir, sh.Name()))
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			out = append(out, "sha256:"+e.Name())
		}
	}
	return out, nil
}
