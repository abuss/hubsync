package client

import (
	"context"
	"crypto/sha256"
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

// SyncFolder pushes one folder's local diff and applies the hub's response.
func (c *Client) SyncFolder(ctx context.Context, entry config.SyncEntry) error {
	if c.paused.Load() {
		return nil
	}
	c.syncMu.Lock()
	defer c.syncMu.Unlock()
	st := c.index.Folder(entry.Folder)
	adds, mods, dels, err := c.scanner.Scan(entry.LocalPath, st)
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
	for _, op := range adds {
		if err := c.ensureBlob(ctx, entry, op); err != nil {
			return err
		}
	}
	for _, op := range mods {
		if err := c.ensureBlob(ctx, entry, op); err != nil {
			return err
		}
	}
	resp, err := c.http.Sync(ctx, protocol.SyncRequest{
		ClientID:  c.cfg.ClientID,
		Folder:    entry.Folder,
		CursorSeq: st.Cursor,
		Adds:      adds,
		Mods:      mods,
		Dels:      dels,
	})
	if err != nil {
		return err
	}
	for _, r := range resp.Rejected {
		log.Printf("hubsync: %s rejected: %s", r.Path, r.Reason)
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
	if resp.RescanRequired || len(resp.Rejected) > 0 {
		// Rejected ops (e.g. compare-and-delete misses) mean local and hub
		// diverged; a manifest pass reconciles everything for this folder.
		if err := c.rescanFolder(ctx, entry, st); err != nil {
			return err
		}
	}
	st.Cursor = resp.ServerSeq
	return c.index.Save(c.indexPath)
}

// ensureBlob uploads local content to the hub when the hub lacks the hash.
func (c *Client) ensureBlob(ctx context.Context, entry config.SyncEntry, op protocol.FileOp) error {
	has, err := c.http.HasBlob(ctx, op.Hash)
	if err != nil {
		return err
	}
	if has {
		return nil
	}
	f, err := os.Open(filepath.Join(entry.LocalPath, filepath.FromSlash(op.Path)))
	if err != nil {
		return err
	}
	defer f.Close()
	return c.http.PutBlob(ctx, op.Hash, f)
}

// applyOneOp writes or deletes one hub op locally and updates the index entry.
func (c *Client) applyOneOp(ctx context.Context, entry config.SyncEntry, st *FolderState, op protocol.Op) error {
	rel, ok := strings.CutPrefix(op.Path, entry.Folder+"/")
	if !ok || rel == "" || rel == ".." || strings.HasPrefix(rel, "../") || strings.HasPrefix(rel, "/") {
		return nil // foreign or unsafe path; hub validates, this is belt-and-braces
	}
	target := filepath.Join(entry.LocalPath, filepath.FromSlash(rel))
	switch op.Op {
	case "put":
		if e, ok := st.Files[rel]; ok && e.Hash == op.Hash {
			return nil // already have this exact content (self-echo)
		}
		if err := c.writeBlob(ctx, op.Hash, op.Size, target); err != nil {
			return err
		}
		st.Files[rel] = FileEntry{Size: op.Size, MTime: statMTime(target), Hash: op.Hash}
	case "del":
		if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
			return err
		}
		delete(st.Files, rel)
	}
	return nil
}

func statMTime(path string) int64 {
	if info, err := os.Stat(path); err == nil {
		return info.ModTime().Unix()
	}
	return time.Now().Unix()
}

// writeBlob downloads a hub blob, verifies its sha256 while streaming, and
// replaces target atomically (tmp → fsync → rename).
func (c *Client) writeBlob(ctx context.Context, hash string, size int64, target string) error {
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
	return os.Rename(tmp, target)
}

// rescanFolder reconciles a whole folder against the hub manifest: live rows
// are (re)downloaded when the index disagrees, tombstones remove local copies.
func (c *Client) rescanFolder(ctx context.Context, entry config.SyncEntry, st *FolderState) error {
	rows, err := c.http.Manifest(ctx, entry.Folder)
	if err != nil {
		return err
	}
	for _, r := range rows {
		rel, ok := strings.CutPrefix(r.Path, entry.Folder+"/")
		if !ok || rel == "" || rel == ".." || strings.HasPrefix(rel, "../") {
			continue
		}
		target := filepath.Join(entry.LocalPath, filepath.FromSlash(rel))
		if r.Deleted {
			if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
				return err
			}
			delete(st.Files, rel)
			continue
		}
		if e, ok := st.Files[rel]; ok && e.Hash == r.Hash {
			continue // index already agrees with the hub
		}
		if err := c.writeBlob(ctx, r.Hash, r.Size, target); err != nil {
			return err
		}
		st.Files[rel] = FileEntry{Size: r.Size, MTime: statMTime(target), Hash: r.Hash}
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
