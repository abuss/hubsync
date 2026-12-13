package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hubsync/internal/config"
	"hubsync/internal/protocol"
)

// subscribeTimeout outlasts the server's 60s hold so the client sees the
// server's empty-timeout response rather than cutting the request short.
const subscribeTimeout = 75 * time.Second

// guardRecheckDelay is how long after a scan that skipped in-progress files
// the client looks at them again (the guard window is 1s).
const guardRecheckDelay = 1500 * time.Millisecond

// Client syncs configured folders against one hub. All index mutation goes
// through syncMu; the watcher, the Run loop and rechecks serialize on it.
// ponytail: one global lock per client, per-folder locks if folders grow hot
type Client struct {
	cfg              *config.ClientConfig
	index            *Index
	indexPath        string
	http             *HTTPClient
	scanner          *Scanner
	syncMu           sync.Mutex
	paused           atomic.Bool
	settle           time.Duration
	rescanInterval   time.Duration
	fallbackInterval time.Duration
}

func New(cfg *config.ClientConfig, index *Index) (*Client, error) {
	for _, e := range cfg.Sync {
		if err := os.MkdirAll(e.LocalPath, 0o755); err != nil {
			return nil, err
		}
	}
	settle, err := time.ParseDuration(cfg.Poll.SettleDebounce)
	if err != nil {
		return nil, err
	}
	rescan, err := time.ParseDuration(cfg.Poll.RescanInterval)
	if err != nil {
		return nil, err
	}
	fallback, err := time.ParseDuration(cfg.Poll.FallbackInterval)
	if err != nil {
		return nil, err
	}
	return &Client{
		cfg:              cfg,
		index:            index,
		indexPath:        filepath.Join(config.ExpandHome(cfg.DataDir), "index.json"),
		http:             NewHTTPClient(cfg.Hub, cfg.ClientID, cfg.Token),
		scanner:          &Scanner{Ex: NewExclude(cfg.Exclude)},
		settle:           settle,
		rescanInterval:   rescan,
		fallbackInterval: fallback,
	}, nil
}

func (c *Client) entryForFolder(folder string) (config.SyncEntry, bool) {
	for _, e := range c.cfg.Sync {
		if e.Folder == folder {
			return e, true
		}
	}
	return config.SyncEntry{}, false
}

// Run is the client's main loop: bootstrap push, filesystem watcher, safety-net
// rescan, and a long-poll subscribe for hub changes and commands.
func (c *Client) Run(ctx context.Context) error {
	c.syncAll(ctx)
	w, err := newWatcher(c.cfg.Sync, c.settle, func(folder string) {
		if entry, ok := c.entryForFolder(folder); ok {
			if err := c.SyncFolder(ctx, entry); err != nil {
				log.Printf("hubsync: sync %s: %v", folder, err)
			}
		}
	})
	if err != nil {
		return err
	}
	defer w.Close()

	rescan := time.NewTicker(c.rescanInterval)
	defer rescan.Stop()
	consecFails := 0
	for {
		if ctx.Err() != nil {
			return nil
		}
		cursors := map[string]int64{}
		for _, e := range c.cfg.Sync {
			cursors[e.Folder] = c.index.Folder(e.Folder).Cursor
		}
		sctx, cancel := context.WithTimeout(ctx, subscribeTimeout)
		resp, err := c.http.Subscribe(sctx, cursors)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			consecFails++
			if consecFails >= 5 {
				// degraded mode: keep trying to sync at the fallback interval
				c.syncAll(ctx)
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(c.fallbackInterval):
				}
			} else {
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(time.Second):
				}
			}
			continue
		}
		consecFails = 0
		if c.paused.Load() {
			// Paused: stay subscribed so resume/trigger still arrive, but
			// apply nothing; cursors don't move, so resume catches up.
			c.handleCommands(ctx, resp.Commands)
			continue
		}
		c.applyResponse(ctx, resp)
		select {
		case <-ctx.Done():
			return nil
		case <-rescan.C:
			c.syncAll(ctx)
		default:
		}
	}
}

func (c *Client) syncAll(ctx context.Context) {
	for _, e := range c.cfg.Sync {
		if err := c.SyncFolder(ctx, e); err != nil {
			log.Printf("hubsync: sync %s: %v", e.Folder, err)
		}
	}
}

func (c *Client) handleCommands(ctx context.Context, cmds []protocol.Command) {
	for _, cmd := range cmds {
		switch cmd.Cmd {
		case "pause":
			c.paused.Store(true)
		case "resume":
			c.paused.Store(false)
			c.syncAll(ctx)
		case "trigger_sync":
			c.syncAll(ctx)
		}
	}
}

// SyncFolder pulls the hub's pending ops first, then pushes the local diff.
// Pull-first matters for fresh clients: an empty index would otherwise make
// the scanner emit deletes for every hub-known file before anything is pulled.
func (c *Client) SyncFolder(ctx context.Context, entry config.SyncEntry) error {
	if c.paused.Load() {
		return nil
	}
	c.syncMu.Lock()
	defer c.syncMu.Unlock()
	st := c.index.Folder(entry.Folder)

	// Phase 1: pull. Empty diff → the hub only returns ops past our cursor.
	resp, err := c.http.Sync(ctx, protocol.SyncRequest{
		ClientID:  c.cfg.ClientID,
		Folder:    entry.Folder,
		CursorSeq: st.Cursor,
	})
	if err != nil {
		return err
	}
	prefix := entry.Folder + "/"
	for _, op := range resp.Ops {
		if !strings.HasPrefix(op.Path, prefix) {
			continue
		}
		if err := c.applyOneOp(ctx, entry, st, op); err != nil {
			log.Printf("hubsync: apply %s: %v", op.Path, err)
		}
	}
	if resp.RescanRequired || (st.Cursor == 0 && len(st.Files) > 0) {
		// A zero cursor alongside a populated index means the index belongs to
		// an earlier hub (fresh hub URL or wiped dataDir): reconcile the index
		// against the manifest, not just the disk against the index.
		if err := c.rescanFolder(ctx, entry, st); err != nil {
			return err
		}
	}
	st.Cursor = resp.ServerSeq

	// Phase 2: push the local diff (index now reflects pulled state).
	// Adds stream: each full batch is uploaded and committed while the walk
	// still hashes, so multi-hour initial pushes show progress immediately.
	c.scanner.OnAddChunk = func(chunk []protocol.FileOp) error {
		if err := c.uploadMissing(ctx, entry, chunk); err != nil {
			return err
		}
		return c.sendSync(ctx, entry, st, chunk, nil, nil)
	}
	adds, mods, dels, err := c.scanner.Scan(entry.LocalPath, st)
	c.scanner.OnAddChunk = nil
	if err != nil {
		return err
	}
	if len(c.scanner.GuardSkipped()) > 0 {
		// Files skipped by the in-progress guard get another look shortly.
		time.AfterFunc(guardRecheckDelay, func() {
			if err := c.SyncFolder(context.WithoutCancel(ctx), entry); err != nil {
				log.Printf("hubsync: recheck %s: %v", entry.Folder, err)
			}
		})
	}
	return c.pushDiff(ctx, entry, st, adds, mods, dels)
}

// pushChunk bounds ops per sync request and hashes per blob-check request.
const pushChunk = 1000

// dlWorkers bounds parallel blob downloads during a folder rescan.
const dlWorkers = 8

// pushDiff uploads missing content and commits the scan diff in bounded
// chunks: big initial pushes stay visible in the hub log, survive client
// restarts (already-committed chunks need no rework) and keep the other
// clients pulling immediately instead of waiting for one monolithic request.
func (c *Client) pushDiff(ctx context.Context, entry config.SyncEntry, st *FolderState, adds, mods []protocol.FileOp, dels []protocol.DelOp) error {
	// Interleave per chunk: upload that chunk's content, commit it, move on.
	// A huge initial push therefore starts landing (and stays resumable)
	// after the first thousand files, not after the whole tree uploaded.
	for i := 0; i < len(adds); i += pushChunk {
		chunk := adds[i:min(i+pushChunk, len(adds))]
		if err := c.uploadMissing(ctx, entry, chunk); err != nil {
			return err
		}
		if err := c.sendSync(ctx, entry, st, chunk, nil, nil); err != nil {
			return err
		}
	}
	for i := 0; i < len(mods); i += pushChunk {
		chunk := mods[i:min(i+pushChunk, len(mods))]
		if err := c.uploadMissing(ctx, entry, chunk); err != nil {
			return err
		}
		if err := c.sendSync(ctx, entry, st, nil, chunk, nil); err != nil {
			return err
		}
	}
	for i := 0; i < len(dels); i += pushChunk {
		if err := c.sendSync(ctx, entry, st, nil, nil, dels[i:min(i+pushChunk, len(dels))]); err != nil {
			return err
		}
	}
	return nil
}

// sendSync commits one ops batch and folds the hub's reply into st.
func (c *Client) sendSync(ctx context.Context, entry config.SyncEntry, st *FolderState, a []protocol.FileOp, m []protocol.FileOp, d []protocol.DelOp) error {
	resp, err := c.http.Sync(ctx, protocol.SyncRequest{
		ClientID: c.cfg.ClientID, Folder: entry.Folder, CursorSeq: st.Cursor,
		Adds: a, Mods: m, Dels: d,
	})
	if err != nil {
		return err
	}
	for _, r := range resp.Rejected {
		log.Printf("hubsync: %s rejected: %s", r.Path, r.Reason)
	}
	for _, op := range resp.Ops {
		if !strings.HasPrefix(op.Path, entry.Folder+"/") {
			continue
		}
		if err := c.applyOneOp(ctx, entry, st, op); err != nil {
			log.Printf("hubsync: apply %s: %v", op.Path, err)
		}
	}
	st.Cursor = resp.ServerSeq
	if err := c.index.Save(c.indexPath); err != nil {
		return err
	}
	if resp.RescanRequired || len(resp.Rejected) > 0 {
		// Rejected ops (e.g. compare-and-delete misses) mean local and hub
		// diverged; a manifest pass reconciles everything for this folder.
		return c.rescanFolder(ctx, entry, st)
	}
	return nil
}

// uploadMissing batch-asks which content hashes the hub lacks, then streams
// only those blobs. Chunked so a huge diff needs few round-trips, not one
// HEAD per file.
func (c *Client) uploadMissing(ctx context.Context, entry config.SyncEntry, ops []protocol.FileOp) error {
	for i := 0; i < len(ops); i += pushChunk {
		chunk := ops[i:min(i+pushChunk, len(ops))]
		hashes := make([]string, 0, len(chunk))
		seen := make(map[string]bool, len(chunk))
		for _, op := range chunk {
			if !seen[op.Hash] {
				seen[op.Hash] = true
				hashes = append(hashes, op.Hash)
			}
		}
		missing, err := c.http.MissingBlobs(ctx, hashes)
		if err != nil {
			return err
		}
		want := make(map[string]bool, len(missing))
		for _, h := range missing {
			want[h] = true
		}
		for _, op := range chunk {
			if !want[op.Hash] {
				continue
			}
			if err := c.putLocalBlob(ctx, entry, op.Hash, op.Path); err != nil {
				return err
			}
			want[op.Hash] = false // same content elsewhere in the chunk
		}
	}
	return nil
}

func (c *Client) putLocalBlob(ctx context.Context, entry config.SyncEntry, hash, rel string) error {
	f, err := os.Open(filepath.Join(entry.LocalPath, filepath.FromSlash(rel)))
	if err != nil {
		return err
	}
	defer f.Close()
	return c.http.PutBlob(ctx, hash, f)
}

// applyOneOp writes or deletes one hub op locally and updates the index entry.
// A put is skipped when the local file differs from the index (a local edit
// the push phase hasn't sent yet) — local wins until pushed, then LWW decides.
func (c *Client) applyOneOp(ctx context.Context, entry config.SyncEntry, st *FolderState, op protocol.Op) error {
	rel, ok := strings.CutPrefix(op.Path, entry.Folder+"/")
	if !ok || rel == "" || rel == ".." || strings.HasPrefix(rel, "../") || strings.HasPrefix(rel, "/") {
		return nil // foreign or unsafe path; hub validates, this is belt-and-braces
	}
	target := filepath.Join(entry.LocalPath, filepath.FromSlash(rel))
	switch op.Op {
	case "put":
		if e, ok := st.Files[rel]; ok && e.Hash == op.Hash {
			// Same content: a mode-only change still needs applying (chmod
			// propagation) — without re-downloading. Unpushed local edits
			// are left for the push phase; LWW decides.
			if op.Mode > 0 && e.Mode != op.Mode && !locallyModified(target, e) {
				if err := os.Chmod(target, os.FileMode(op.Mode)); err != nil {
					log.Printf("hubsync: %s: mode apply failed: %v", target, err)
				} else {
					e.Mode = op.Mode
					st.Files[rel] = e
				}
			}
			return nil // already have this exact content (self-echo)
		}
		if locallyModified(target, st.Files[rel]) {
			return nil // unpushed local edit; the push phase sends it, LWW decides
		}
		if err := c.writeBlob(ctx, op.Hash, op.Size, op.MTime, op.Mode, target); err != nil {
			return err
		}
		st.Files[rel] = FileEntry{Size: op.Size, MTime: statMTime(target), Hash: op.Hash, Mode: op.Mode}
	case "del":
		if locallyModified(target, st.Files[rel]) {
			return nil // unpushed local edit survives until pushed
		}
		if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
			return err
		}
		delete(st.Files, rel)
	}
	return nil
}

// locallyModified reports whether target exists and differs from its index
// entry (size or mtime changed since the last sync).
func locallyModified(target string, prev FileEntry) bool {
	info, err := os.Stat(target)
	if err != nil {
		return false // gone; dels handle it
	}
	return info.Size() != prev.Size || info.ModTime().Unix() != prev.MTime
}

func statMTime(path string) int64 {
	if info, err := os.Stat(path); err == nil {
		return info.ModTime().Unix()
	}
	return time.Now().Unix()
}

// writeBlob downloads a hub blob, verifies its sha256 while streaming, and
// replaces target atomically (tmp → fsync → rename). When mtime > 0 the
// sender's modification time is restored and when mode > 0 the sender's
// permission bits are applied, so scripts stay runnable and times stay
// consistent on every machine; 0 (older peers) means keep the local values.
func (c *Client) writeBlob(ctx context.Context, hash string, size, mtime int64, mode uint32, target string) error {
	rc, err := c.http.GetBlob(ctx, hash)
	if err != nil {
		return err
	}
	defer rc.Close()
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	tmp := target + ".hubsync-tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), rc)
	if err == nil && fmt.Sprintf("%x", h.Sum(nil)) != strings.TrimPrefix(hash, "sha256:") {
		err = fmt.Errorf("hubsync: blob %s failed hash verification", hash)
	}
	if err == nil && size > 0 && n != size {
		err = fmt.Errorf("hubsync: blob %s size %d != %d", hash, n, size)
	}
	if err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	f.Sync()
	f.Close()
	if err := os.Rename(tmp, target); err != nil {
		return err
	}
	if mtime > 0 {
		if err := os.Chtimes(target, time.Unix(mtime, 0), time.Unix(mtime, 0)); err != nil {
			log.Printf("hubsync: %s: mtime restore failed: %v", target, err)
		}
	}
	if mode > 0 {
		if err := os.Chmod(target, os.FileMode(mode)); err != nil {
			log.Printf("hubsync: %s: mode restore failed: %v", target, err)
		}
	}
	return nil
}

// rescanFolder reconciles a whole folder against the hub manifest: live rows
// are (re)downloaded when the index disagrees, tombstones remove local copies.
func (c *Client) rescanFolder(ctx context.Context, entry config.SyncEntry, st *FolderState) error {
	rows, err := c.http.Manifest(ctx, entry.Folder)
	if err != nil {
		return err
	}
	live := make(map[string]bool, len(rows))
	type dl struct {
		i      int
		rel    string
		hash   string
		size   int64
		mtime  int64
		mode   uint32
		target string
	}
	var todo []dl
	for _, r := range rows {
		rel, ok := strings.CutPrefix(r.Path, entry.Folder+"/")
		if !ok || rel == "" || rel == ".." || strings.HasPrefix(rel, "../") {
			continue
		}
		if r.Deleted {
			target := filepath.Join(entry.LocalPath, filepath.FromSlash(rel))
			if locallyModified(target, st.Files[rel]) {
				// Unpushed local edit: same guard as the pull path — keep the
				// file; the next scan re-pushes it and LWW resurrects the hub.
				log.Printf("hubsync: %s: hub tombstoned but local edit unpushed, keeping", r.Path)
				continue
			}
			if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
				if !os.IsPermission(err) {
					return err
				}
				log.Printf("hubsync: %s: local file not deletable, skipping", r.Path)
			}
			delete(st.Files, rel)
			continue
		}
		live[rel] = true
		if e, ok := st.Files[rel]; ok && e.Hash == r.Hash {
			// Content agrees; reconcile a drifted permission mode (a receiver
			// that landed the file before mode apply). Unpushed local chmods
			// (index mode != disk mode) are left alone — the scanner pushes
			// those and LWW decides.
			if r.Mode > 0 && e.Mode > 0 && e.Mode != r.Mode {
				target := filepath.Join(entry.LocalPath, filepath.FromSlash(rel))
				if info, err := os.Lstat(target); err == nil && uint32(info.Mode().Perm()) == e.Mode {
					if err := os.Chmod(target, os.FileMode(r.Mode)); err != nil {
						log.Printf("hubsync: %s: mode reconcile failed: %v", r.Path, err)
					} else {
						e.Mode = r.Mode
						st.Files[rel] = e
					}
				}
			}
			continue // index already agrees with the hub
		}
		todo = append(todo, dl{i: len(todo), rel: rel, hash: r.Hash, size: r.Size, mtime: r.MTime, mode: r.Mode,
			target: filepath.Join(entry.LocalPath, filepath.FromSlash(rel))})
	}
	// Downloads run on a small pool: per-file round trips dominate the wall
	// clock of a cross-merge over a hundred thousand files. writeBlob stages
	// a per-target tmp file and renames, so concurrent lanes are safe; the
	// st.Files map is only touched in this goroutine.
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type res struct {
		i int
		e FileEntry
	}
	jobs := make(chan dl)
	done := make(chan res, len(todo))
	var fails []error
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < min(dlWorkers, len(todo)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				err := c.writeBlob(cctx, j.hash, j.size, j.mtime, j.mode, j.target)
				switch {
				case err == nil:
					done <- res{j.i, FileEntry{Size: j.size, MTime: statMTime(j.target), Hash: j.hash, Mode: j.mode}}
				case errors.Is(err, ErrBlobGone):
					log.Printf("hubsync: %s: hub lost the blob, skipping", entry.Folder+"/"+j.rel)
				case os.IsPermission(err):
					log.Printf("hubsync: %s: local file not writable, skipping", entry.Folder+"/"+j.rel)
				default:
					mu.Lock()
					fails = append(fails, err)
					mu.Unlock()
					cancel() // stop the remaining lanes
				}
			}
		}()
	}
	for _, t := range todo {
		jobs <- t
	}
	close(jobs)
	wg.Wait()
	close(done)
	for d := range done {
		st.Files[todo[d.i].rel] = d.e
	}
	if len(fails) > 0 {
		return fails[0]
	}
	// Index entries with no hub row at all mean the hub lost the file (wiped
	// history or rejected push); drop them so the next scan re-pushes.
	for rel := range st.Files {
		if !live[rel] {
			delete(st.Files, rel)
		}
	}
	return nil
}

// applyResponse routes a subscribe response's ops to their folders, updates
// cursors and saves, then handles commands outside the lock.
func (c *Client) applyResponse(ctx context.Context, resp *protocol.SyncResponse) {
	c.syncMu.Lock()
	rejectedFolders := map[string]bool{}
	for _, r := range resp.Rejected {
		if folder, _, ok := strings.Cut(r.Path, "/"); ok {
			rejectedFolders[folder] = true
		}
	}
	touched := map[string]bool{}
	for _, op := range resp.Ops {
		folder, _, ok := strings.Cut(op.Path, "/")
		if !ok {
			continue
		}
		entry, ok := c.entryForFolder(folder)
		if !ok {
			continue // folder not configured on this client
		}
		if err := c.applyOneOp(ctx, entry, c.index.Folder(folder), op); err != nil {
			log.Printf("hubsync: apply %s: %v", op.Path, err)
			rejectedFolders[folder] = true
		}
		touched[folder] = true
	}
	for folder := range rejectedFolders {
		touched[folder] = true
	}
	if resp.RescanRequired {
		for _, e := range c.cfg.Sync {
			if err := c.rescanFolder(ctx, e, c.index.Folder(e.Folder)); err != nil {
				log.Printf("hubsync: rescan %s: %v", e.Folder, err)
			}
			touched[e.Folder] = true
		}
	}
	for folder := range touched {
		c.index.Folder(folder).Cursor = resp.ServerSeq
	}
	if len(touched) > 0 {
		if err := c.index.Save(c.indexPath); err != nil {
			log.Printf("hubsync: save index: %v", err)
		}
	}
	c.syncMu.Unlock()
	c.handleCommands(ctx, resp.Commands)
}
