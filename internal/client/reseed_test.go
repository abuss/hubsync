package client

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"hubsync/internal/protocol"
)

func sha256hex(content string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content)))
}

// TestReseedUploadsOnlyMissingBlobs verifies reseed consults the hub for
// missing blobs, uploads exactly those (deduped by hash), and counts
// unreadable files as failures instead of aborting.
func TestReseedUploadsOnlyMissingBlobs(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.bin"), []byte("AAA"), 0o644)
	os.WriteFile(filepath.Join(dir, "b.bin"), []byte("BBB"), 0o644)
	os.WriteFile(filepath.Join(dir, "c.bin"), []byte("AAA"), 0o644) // same content as a.bin
	hashA, hashB, hashD := sha256hex("AAA"), sha256hex("BBB"), sha256hex("DDD")

	var mu sync.Mutex
	put := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/blobs/has":
			var req protocol.BlobsHasRequest
			json.NewDecoder(r.Body).Decode(&req)
			var missing []string
			for _, h := range req.Hashes {
				if h == hashB || h == hashD {
					missing = append(missing, h)
				}
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(protocol.BlobsHasResponse{Missing: missing})
		case strings.HasPrefix(r.URL.Path, "/v1/blobs/"):
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			put[r.URL.Path[len("/v1/blobs/"):]] = string(body)
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// d.bin is indexed but absent from disk (e.g. root-owned or deleted).
	ix := &Index{Folders: map[string]*FolderState{
		"devel": {Files: map[string]FileEntry{
			"a.bin": {Size: 3, Hash: hashA},
			"b.bin": {Size: 3, Hash: hashB},
			"c.bin": {Size: 3, Hash: hashA},
			"d.bin": {Size: 3, Hash: hashD},
		}},
	}}
	roots := map[string]string{"devel": dir}
	hc := NewHTTPClient(srv.URL, "test", "tok")

	rep, err := Reseed(context.Background(), hc, ix, roots, 4, func(string, ...any) {})
	if err != nil {
		t.Fatalf("Reseed: %v", err)
	}
	if rep.Entries != 3 {
		t.Errorf("Entries = %d, want 3 (hashes deduped)", rep.Entries)
	}
	if rep.Missing != 2 {
		t.Errorf("Missing = %d, want 2", rep.Missing)
	}
	if rep.Uploaded != 1 {
		t.Errorf("Uploaded = %d, want 1", rep.Uploaded)
	}
	if rep.Failed != 1 {
		t.Errorf("Failed = %d, want 1 (d.bin unreadable)", rep.Failed)
	}
	if rep.Bytes != 3 {
		t.Errorf("Bytes = %d, want 3", rep.Bytes)
	}
	if got := put[hashB]; got != "BBB" {
		t.Errorf("put[%s] = %q, want BBB", hashB[:14], got)
	}
	if len(put) != 1 {
		t.Errorf("uploaded %d blobs, want exactly 1 (only the missing one)", len(put))
	}
}