package client

import (
	"context"
	"os"
	"path/filepath"
	"sync"
)

// ReseedReport counts what a reseed pass did. Entries is the number of
// distinct indexed hashes considered; Failed covers unreadable files and
// hub rejections (e.g. 409 hash mismatch for stale index entries).
type ReseedReport struct {
	Entries  int
	Missing  int
	Uploaded int
	Failed   int
	Bytes    int64
}

// Reseed heals a hub whose blob store lost content: for every distinct hash
// in the index it asks the hub which blobs are missing and uploads local
// copies of those. Head rows already reference the hashes, so no sync ops
// are involved — only blob PUTs. Duplicate content at multiple paths is
// uploaded once.
func Reseed(ctx context.Context, hc *HTTPClient, ix *Index, roots map[string]string, workers int, logf func(format string, args ...any)) (ReseedReport, error) {
	type item struct{ hash, path string; size int64 }
	seen := make(map[string]bool)
	var items []item
	for folder, st := range ix.Folders {
		root, ok := roots[folder]
		if !ok || st == nil {
			continue
		}
		for rel, e := range st.Files {
			if e.Hash == "" || seen[e.Hash] {
				continue
			}
			seen[e.Hash] = true
			items = append(items, item{hash: e.Hash, path: filepath.Join(root, rel), size: e.Size})
		}
	}
	var rep ReseedReport
	rep.Entries = len(items)

	var missing []item
	for i := 0; i < len(items); i += 1000 {
		end := i + 1000
		if end > len(items) {
			end = len(items)
		}
		hashes := make([]string, 0, end-i)
		for _, it := range items[i:end] {
			hashes = append(hashes, it.hash)
		}
		gone, err := hc.MissingBlobs(ctx, hashes)
		if err != nil {
			return rep, err
		}
		goneSet := make(map[string]bool, len(gone))
		for _, h := range gone {
			goneSet[h] = true
		}
		for _, it := range items[i:end] {
			if goneSet[it.hash] {
				missing = append(missing, it)
			}
		}
		logf("reseed: checked %d/%d hashes against hub", end, len(items))
	}
	rep.Missing = len(missing)
	logf("reseed: %d blobs missing on hub, uploading", rep.Missing)

	if workers < 1 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	var mu sync.Mutex
	var wg sync.WaitGroup
	done := 0
	for _, it := range missing {
		wg.Add(1)
		go func(it item) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			f, err := os.Open(it.path)
			if err != nil {
				mu.Lock()
				rep.Failed++
				mu.Unlock()
				logf("reseed: %s: open: %v", it.hash[:16], err)
				return
			}
			defer f.Close()
			if err := hc.PutBlob(ctx, it.hash, f); err != nil {
				mu.Lock()
				rep.Failed++
				mu.Unlock()
				logf("reseed: %s: put: %v", it.hash[:16], err)
				return
			}
			mu.Lock()
			rep.Uploaded++
			rep.Bytes += it.size
			done++
			if done%500 == 0 || done == rep.Missing {
				logf("reseed: %d/%d uploaded (%.1f GB)", done, rep.Missing, float64(rep.Bytes)/(1<<30))
			}
			mu.Unlock()
		}(it)
	}
	wg.Wait()
	return rep, nil
}