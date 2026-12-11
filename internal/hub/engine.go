package hub

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/protocol"
)

// opWindow caps ops per response; beyond it the client must rescan (spec §5.3).
const opWindow = 5000

type Engine struct {
	DB     *DB
	Blobs  *blobstore.Store
	notify chan struct{}
}

func NewEngine(db *DB, blobs *blobstore.Store) *Engine {
	return &Engine{DB: db, Blobs: blobs, notify: make(chan struct{}, 1)}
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

func (e *Engine) wake() {
	select {
	case e.notify <- struct{}{}:
	default:
	}
}

type putOp struct {
	full     string
	hash     string
	size     int64
	mode     uint32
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
			puts = append(puts, putOp{req.Folder + "/" + rel, op.Hash, op.Size, op.Mode, op.BaseHash})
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
		res, err := conn.ExecContext(ctx, `INSERT INTO changes (op, path, hash, size, mode, actor, ts) VALUES ('put',?,?,?,?,?,?)`,
			p.full, p.hash, p.size, p.mode, req.ClientID, now)
		if err != nil {
			return fail(err)
		}
		seq, _ := res.LastInsertId()
		if _, err := conn.ExecContext(ctx, `INSERT INTO head (path, seq, hash, size, mode, deleted) VALUES (?,?,?,?,?,0)
			ON CONFLICT(path) DO UPDATE SET seq=excluded.seq, hash=excluded.hash, size=excluded.size, mode=excluded.mode, deleted=0`,
			p.full, seq, p.hash, p.size, p.mode); err != nil {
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
	return e.responseFor(req, rejected)
}

// responseFor builds the ops-since-cursor part of a sync response.
func (e *Engine) responseFor(req protocol.SyncRequest, rejected []protocol.Rejected) (*protocol.SyncResponse, error) {
	prefix := req.Folder + "/"
	rows, err := e.DB.Query(`SELECT seq, op, path, COALESCE(hash,''), COALESCE(size,0), COALESCE(mode,0)
		FROM changes WHERE seq > ? AND substr(path,1,?)=? ORDER BY seq LIMIT ?`,
		req.CursorSeq, len(prefix), prefix, opWindow+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	resp := &protocol.SyncResponse{Rejected: rejected}
	for rows.Next() {
		var o protocol.Op
		if err := rows.Scan(&o.Seq, &o.Op, &o.Path, &o.Hash, &o.Size, &o.Mode); err != nil {
			return nil, err
		}
		resp.Ops = append(resp.Ops, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(resp.Ops) > opWindow {
		resp.Ops = resp.Ops[:opWindow]
		resp.RescanRequired = true
	}
	if err := e.DB.QueryRow(`SELECT COALESCE(MAX(seq),0) FROM changes`).Scan(&resp.ServerSeq); err != nil {
		return nil, err
	}
	return resp, nil
}
