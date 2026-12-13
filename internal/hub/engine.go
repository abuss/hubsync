package hub

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/protocol"
)

// opWindow caps ops per response; beyond it the client must rescan (spec §5.3).
const opWindow = 5000

type Engine struct {
	DB         *DB
	Blobs      *blobstore.Store
	Compaction CompactConfig
	notifyMu   sync.Mutex
	notifySubs map[chan struct{}]bool // one per active Subscribe; wake broadcasts
}

func NewEngine(db *DB, blobs *blobstore.Store) *Engine {
	return &Engine{DB: db, Blobs: blobs, notifySubs: map[chan struct{}]bool{}}
}

func validFolder(name string) bool {
	return name != "" && name != "." && name != ".." &&
		!strings.Contains(name, "/") && !strings.Contains(name, "\\")
}

// validRelPath normalizes p and reports whether it is safe as folder-relative.
func validRelPath(p string) (string, bool) {
	if p == "" {
		return "", false
	}
	c := path.Clean(strings.ReplaceAll(p, "\\", "/"))
	if c == ".." || strings.HasPrefix(c, "../") || strings.HasPrefix(c, "/") {
		return "", false
	}
	return c, true
}

// wake notifies every active subscriber. A single channel would only wake one
// waiter per push, starving the rest until their hold timeout.
func (e *Engine) wake() {
	e.notifyMu.Lock()
	defer e.notifyMu.Unlock()
	for ch := range e.notifySubs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

type putOp struct {
	full     string
	hash     string
	size     int64
	mode     uint32
	mtime    int64
	baseHash string
}

// ApplySync applies one client's diff for one folder in a single
// BEGIN IMMEDIATE transaction, assigning server sequence numbers. Later
// arrivals win (LWW); overwrites of a different base hash are logged.
func (e *Engine) ApplySync(req protocol.SyncRequest) (*protocol.SyncResponse, error) {
	if !validFolder(req.Folder) {
		return nil, fmt.Errorf("invalid folder %q", req.Folder)
	}
	if req.ClientID == "" {
		return nil, fmt.Errorf("invalid clientId")
	}
	// Validate every path before writing: one bad path rejects the request.
	var puts []putOp
	var dels []protocol.DelOp
	var rejected []protocol.Rejected
	for _, list := range [][]protocol.FileOp{req.Adds, req.Mods} {
		for _, op := range list {
			rel, ok := validRelPath(op.Path)
			if !ok {
				return nil, fmt.Errorf("invalid path %q", op.Path)
			}
			if !e.Blobs.Has(op.Hash) {
				rejected = append(rejected, protocol.Rejected{Path: req.Folder + "/" + rel, Reason: "blob missing"})
				continue
			}
			puts = append(puts, putOp{req.Folder + "/" + rel, op.Hash, op.Size, op.Mode, op.MTime, op.BaseHash})
		}
	}
	for _, d := range req.Dels {
		rel, ok := validRelPath(d.Path)
		if !ok {
			return nil, fmt.Errorf("invalid path %q", d.Path)
		}
		dels = append(dels, protocol.DelOp{Path: req.Folder + "/" + rel, ExpectedHash: d.ExpectedHash})
	}

	now := time.Now().UnixMilli()
	ctx := context.Background()
	conn, err := e.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return nil, err
	}
	fail := func(err error) (*protocol.SyncResponse, error) {
		conn.ExecContext(ctx, "ROLLBACK")
		return nil, err
	}

	for _, p := range puts {
		var curHash sql.NullString
		var deleted int
		err := conn.QueryRowContext(ctx, `SELECT hash, deleted FROM head WHERE path=?`, p.full).Scan(&curHash, &deleted)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fail(err)
		}
		if err == nil && deleted == 0 && curHash.Valid && p.baseHash != "" && curHash.String != p.baseHash {
			if _, err := conn.ExecContext(ctx, `INSERT INTO overwrites (ts, actor, path, replaced_hash) VALUES (?,?,?,?)`,
				now, req.ClientID, p.full, curHash.String); err != nil {
				return fail(err)
			}
		}
		res, err := conn.ExecContext(ctx, `INSERT INTO changes (op, path, hash, size, mode, mtime, actor, ts) VALUES ('put',?,?,?,?,?,?,?)`,
			p.full, p.hash, p.size, p.mode, p.mtime, req.ClientID, now)
		if err != nil {
			return fail(err)
		}
		seq, _ := res.LastInsertId()
		if _, err := conn.ExecContext(ctx, `INSERT INTO head (path, seq, hash, size, mode, mtime, deleted) VALUES (?,?,?,?,?,?,0)
			ON CONFLICT(path) DO UPDATE SET seq=excluded.seq, hash=excluded.hash, size=excluded.size, mode=excluded.mode, mtime=excluded.mtime, deleted=0`,
			p.full, seq, p.hash, p.size, p.mode, p.mtime); err != nil {
			return fail(err)
		}
	}
	for _, d := range dels {
		var curHash sql.NullString
		var deleted int
		err := conn.QueryRowContext(ctx, `SELECT hash, deleted FROM head WHERE path=?`, d.Path).Scan(&curHash, &deleted)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fail(err)
		}
		if err != nil || deleted == 1 || !curHash.Valid || curHash.String != d.ExpectedHash {
			rejected = append(rejected, protocol.Rejected{Path: d.Path, Reason: "hash mismatch"})
			continue
		}
		res, err := conn.ExecContext(ctx, `INSERT INTO changes (op, path, actor, ts) VALUES ('del',?,?,?)`, d.Path, req.ClientID, now)
		if err != nil {
			return fail(err)
		}
		seq, _ := res.LastInsertId()
		if _, err := conn.ExecContext(ctx, `UPDATE head SET seq=?, deleted=1, hash=NULL, size=0 WHERE path=?`, seq, d.Path); err != nil {
			return fail(err)
		}
	}
	if _, err := conn.ExecContext(ctx, `UPDATE clients SET last_seen=? WHERE id=?`, now, req.ClientID); err != nil {
		return fail(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT OR IGNORE INTO client_folders (client_id, folder) VALUES (?,?)`, req.ClientID, req.Folder); err != nil {
		return fail(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE client_folders SET cursor_seq=MAX(cursor_seq,?) WHERE client_id=? AND folder=?`,
		req.CursorSeq, req.ClientID, req.Folder); err != nil {
		return fail(err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fail(err)
	}
	e.wake()
	e.MaybeCompact()
	return e.responseFor(req, rejected)
}

// responseFor builds the ops-since-cursor part of a sync response.
func (e *Engine) responseFor(req protocol.SyncRequest, rejected []protocol.Rejected) (*protocol.SyncResponse, error) {
	ops, maxSeq, rescan, err := e.OpsSince(req.Folder, req.CursorSeq, opWindow)
	if err != nil {
		return nil, err
	}
	return &protocol.SyncResponse{ServerSeq: maxSeq, Ops: ops, Rejected: rejected, RescanRequired: rescan}, nil
}

// FolderInfo summarizes one hub folder.
type FolderInfo struct {
	Folder  string
	Entries int64 // non-deleted head rows
	LastSeq int64
}

// ClientInfo is a row for the dashboard client list.
type ClientInfo struct {
	ID       string
	State    string
	LastSeen int64
	Pending  map[string]int64 // per folder: rows newer than the client's cursor
}

// OpsSince returns up to limit+1 ops for a folder after cursor. If more than
// limit exist, rescanRequired is set and ops are truncated to limit. Also
// rescans when a nonzero cursor was compacted past (behind oldest retained seq).
func (e *Engine) OpsSince(folder string, cursor int64, limit int) ([]protocol.Op, int64, bool, error) {
	prefix := folder + "/"
	rows, err := e.DB.Query(`SELECT seq, op, path, COALESCE(hash,''), COALESCE(size,0), COALESCE(mode,0), COALESCE(mtime,0)
		FROM changes WHERE seq > ? AND substr(path,1,?)=? ORDER BY seq LIMIT ?`,
		cursor, len(prefix), prefix, limit+1)
	if err != nil {
		return nil, 0, false, err
	}
	defer rows.Close()
	var ops []protocol.Op
	for rows.Next() {
		var o protocol.Op
		if err := rows.Scan(&o.Seq, &o.Op, &o.Path, &o.Hash, &o.Size, &o.Mode, &o.MTime); err != nil {
			return nil, 0, false, err
		}
		ops = append(ops, o)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, err
	}
	rescan := len(ops) > limit
	if rescan {
		ops = ops[:limit]
	}
	if !rescan && cursor > 0 {
		oldest, err := e.oldestSeq(folder)
		if err != nil {
			return nil, 0, false, err
		}
		if oldest.Valid && cursor < oldest.Int64 {
			rescan = true
		}
	}
	var maxSeq int64
	if err := e.DB.QueryRow(`SELECT COALESCE(MAX(seq),0) FROM changes`).Scan(&maxSeq); err != nil {
		return nil, 0, false, err
	}
	// Cursor ahead of the whole log: the hub's history was reset/replaced
	// under this client; a rescan is the only way back in sync.
	if !rescan && cursor > maxSeq {
		rescan = true
	}
	return ops, maxSeq, rescan, nil
}

// oldestSeq returns MIN(seq) of retained changes for a folder.
func (e *Engine) oldestSeq(folder string) (sql.NullInt64, error) {
	prefix := folder + "/"
	var n sql.NullInt64
	err := e.DB.QueryRow(`SELECT MIN(seq) FROM changes WHERE substr(path,1,?)=?`, len(prefix), prefix).Scan(&n)
	return n, err
}

// Subscribe long-polls: returns as soon as any watched folder has ops past its
// cursor or a command is pending; on timeout returns an empty response carrying
// the current server seq. Commands are consumed by the returned response.
// ctx cancellation (client disconnect) aborts the wait.
func (e *Engine) Subscribe(ctx context.Context, clientID string, cursors map[string]int64, timeout time.Duration) (*protocol.SyncResponse, error) {
	// A subscribe connection is liveness evidence: idle clients (no sync
	// entries yet, or paused) would otherwise never show as seen.
	if _, err := e.DB.ExecContext(ctx, `UPDATE clients SET last_seen=? WHERE id=?`, time.Now().UnixMilli(), clientID); err != nil {
		return nil, err
	}
	// Register before the first check: any commit after registration wakes us.
	ch := make(chan struct{}, 1)
	e.notifyMu.Lock()
	e.notifySubs[ch] = true
	e.notifyMu.Unlock()
	defer func() {
		e.notifyMu.Lock()
		delete(e.notifySubs, ch)
		e.notifyMu.Unlock()
	}()

	deadline := time.Now().Add(timeout)
	for {
		resp, ready, err := e.subscribeCheck(clientID, cursors)
		if err != nil {
			return nil, err
		}
		if ready {
			return resp, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			var maxSeq int64
			if err := e.DB.QueryRow(`SELECT COALESCE(MAX(seq),0) FROM changes`).Scan(&maxSeq); err != nil {
				return nil, err
			}
			return &protocol.SyncResponse{ServerSeq: maxSeq}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch:
		case <-time.After(remaining):
		}
	}
}

func (e *Engine) subscribeCheck(clientID string, cursors map[string]int64) (*protocol.SyncResponse, bool, error) {
	var ops []protocol.Op
	rescan := false
	for folder, cursor := range cursors {
		fops, _, rs, err := e.OpsSince(folder, cursor, opWindow)
		if err != nil {
			return nil, false, err
		}
		ops = append(ops, fops...)
		if rs {
			rescan = true
		}
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Seq < ops[j].Seq })
	cmds := e.ConsumeCommands(clientID)
	if len(ops) == 0 && len(cmds) == 0 {
		return nil, false, nil
	}
	var maxSeq int64
	if err := e.DB.QueryRow(`SELECT COALESCE(MAX(seq),0) FROM changes`).Scan(&maxSeq); err != nil {
		return nil, false, err
	}
	return &protocol.SyncResponse{ServerSeq: maxSeq, Ops: ops, Commands: cmds, RescanRequired: rescan}, true, nil
}

// Manifest returns all head rows for a folder, including deleted tombstones.
func (e *Engine) Manifest(folder string) ([]HeadRow, error) {
	prefix := folder + "/"
	rows, err := e.DB.Query(`SELECT path, seq, COALESCE(hash,''), COALESCE(size,0), COALESCE(mode,0), deleted, COALESCE(mtime,0)
		FROM head WHERE substr(path,1,?)=? ORDER BY path`, len(prefix), prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HeadRow
	for rows.Next() {
		var h HeadRow
		var deleted int
		if err := rows.Scan(&h.Path, &h.Seq, &h.Hash, &h.Size, &h.Mode, &deleted, &h.MTime); err != nil {
			return nil, err
		}
		h.Deleted = deleted == 1
		out = append(out, h)
	}
	return out, rows.Err()
}

// Folders lists every folder present in head with entry count and last seq.
func (e *Engine) Folders() ([]FolderInfo, error) {
	rows, err := e.DB.Query(`SELECT substr(path, 1, instr(path,'/')-1) AS folder,
		SUM(CASE WHEN deleted=0 THEN 1 ELSE 0 END), MAX(seq)
		FROM head GROUP BY folder ORDER BY folder`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FolderInfo
	for rows.Next() {
		var f FolderInfo
		if err := rows.Scan(&f.Folder, &f.Entries, &f.LastSeq); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// IssueCommand validates cmd and queues it for the client; pause/resume also
// flip clients.state.
func (e *Engine) IssueCommand(clientID, cmd string) error {
	switch cmd {
	case "trigger_sync", "pause", "resume":
	default:
		return fmt.Errorf("invalid command %q", cmd)
	}
	if clientID == "" {
		return fmt.Errorf("invalid clientId")
	}
	var exists int
	if err := e.DB.QueryRow(`SELECT 1 FROM clients WHERE id=?`, clientID).Scan(&exists); err != nil {
		return fmt.Errorf("unknown client %q", clientID)
	}
	if cmd == "pause" || cmd == "resume" {
		state := "active"
		if cmd == "pause" {
			state = "paused"
		}
		if _, err := e.DB.Exec(`UPDATE clients SET state=? WHERE id=?`, state, clientID); err != nil {
			return err
		}
	}
	if _, err := e.DB.Exec(`INSERT INTO commands (client_id, cmd) VALUES (?,?)`, clientID, cmd); err != nil {
		return err
	}
	e.wake()
	return nil
}

// ConsumeCommands deletes and returns the client's pending commands.
func (e *Engine) ConsumeCommands(clientID string) []protocol.Command {
	rows, err := e.DB.Query(`SELECT id, cmd FROM commands WHERE client_id=? ORDER BY id`, clientID)
	if err != nil {
		return nil
	}
	var cmds []protocol.Command
	var ids []int64
	for rows.Next() {
		var id int64
		var c protocol.Command
		if err := rows.Scan(&id, &c.Cmd); err != nil {
			continue
		}
		cmds = append(cmds, c)
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		e.DB.Exec(`DELETE FROM commands WHERE id=?`, id)
	}
	return cmds
}

// Clients lists registered clients with per-folder pending counts: change
// rows newer than the client's cursor for that folder. Unlike a raw cursor
// delta this is the real backlog -- an idle folder stays at 0 no matter how
// much other folders' traffic moves the global sequence.
func (e *Engine) Clients() ([]ClientInfo, error) {
	rows, err := e.DB.Query(`SELECT id, state, COALESCE(last_seen,0) FROM clients ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClientInfo
	for rows.Next() {
		var c ClientInfo
		if err := rows.Scan(&c.ID, &c.State, &c.LastSeen); err != nil {
			return nil, err
		}
		c.Pending = map[string]int64{}
		frows, err := e.DB.Query(`SELECT folder, cursor_seq FROM client_folders WHERE client_id=?`, c.ID)
		if err != nil {
			return nil, err
		}
		for frows.Next() {
			var folder string
			var cursor int64
			if err := frows.Scan(&folder, &cursor); err != nil {
				frows.Close()
				return nil, err
			}
			// Escape LIKE metacharacters so a folder named a%b counts only
			// itself, not every folder starting with "a".
			esc := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(folder)
			var n int64
			if err := e.DB.QueryRow(`SELECT COUNT(*) FROM changes
				WHERE seq > ? AND (path = ? OR path LIKE ? ESCAPE '\')`,
				cursor, folder, esc+"/%").Scan(&n); err != nil {
				frows.Close()
				return nil, err
			}
			c.Pending[folder] = n
		}
		frows.Close()
		out = append(out, c)
	}
	return out, rows.Err()
}
