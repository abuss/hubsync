package blobstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func hashOf(b []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(b))
}

func TestPutGetRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("hello hubsync")
	h := hashOf(content)
	if err := s.Put(bytes.NewReader(content), h); err != nil {
		t.Fatal(err)
	}
	if !s.Has(h) {
		t.Error("Has = false after Put")
	}
	if _, err := os.Stat(s.Path(h)); err != nil {
		t.Errorf("blob file missing at %s: %v", s.Path(h), err)
	}
	rc, err := s.Get(h)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, content) {
		t.Errorf("Get = %q, want %q", got, content)
	}
}

func TestPutHashMismatch(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	h := hashOf([]byte("actual content"))
	err := s.Put(strings.NewReader("different content"), h)
	if err == nil {
		t.Fatal("expected error on hash mismatch")
	}
	if s.Has(h) {
		t.Error("Has = true after failed Put")
	}
	// no partial files left behind
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() {
			sub, _ := os.ReadDir(filepath.Join(dir, e.Name()))
			if len(sub) != 0 {
				t.Errorf("leftover files in shard %s", e.Name())
			}
		}
	}
}

func TestPutIdempotent(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	content := []byte("same bytes")
	h := hashOf(content)
	if err := s.Put(bytes.NewReader(content), h); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(bytes.NewReader(content), h); err != nil {
		t.Fatalf("second Put failed: %v", err)
	}
}

func TestGetMissing(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	h := hashOf([]byte("never stored"))
	_, err := s.Get(h)
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Get error = %v, want os.ErrNotExist", err)
	}
}

func TestDelete(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	content := []byte("delete me")
	h := hashOf(content)
	if err := s.Put(bytes.NewReader(content), h); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(h); err != nil {
		t.Fatal(err)
	}
	if s.Has(h) {
		t.Error("Has = true after Delete")
	}
	if err := s.Delete(hashOf([]byte("missing"))); err != nil {
		t.Errorf("Delete of missing blob = %v, want nil", err)
	}
}

func TestList(t *testing.T) {
	dir := t.TempDir()
	s, _ := New(dir)
	h1 := hashOf([]byte("one"))
	h2 := hashOf([]byte("two"))
	s.Put(bytes.NewReader([]byte("one")), h1)
	s.Put(bytes.NewReader([]byte("two")), h2)
	got, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Errorf("List = %v, want 2 hashes", got)
	}
	s.Delete(h1)
	got, _ = s.List()
	if len(got) != 1 || got[0] != h2 {
		t.Errorf("List after delete = %v, want [%s]", got, h2)
	}
}
