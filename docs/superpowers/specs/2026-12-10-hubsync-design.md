# HubSync Design — Server-Authoritative Bidirectional Directory Sync

Date: 2026-12-10
Status: Approved (design phase), pending spec review

## 1. Goal

A hub-and-spoke file synchronization system that keeps directories on multiple
computers in bidirectional sync, with a central hub as the single source of
truth. Conflicts are resolved **server-authoritatively with last-writer-wins**
(server arrival order, not client clocks). Built for personal/small-team use.

### Requirements (agreed)

- Hub holds a **full copy of every synced file** (content-addressed blobs) — the source of truth.
- Clients watch their local folder, push changes to the hub, and receive hub updates.
- **Deletes propagate** to all clients; hub keeps tombstones so stale clients don't resurrect files.
- Conflicts: server-authoritative LWW; overwrites are logged and visible in the web UI.
- **Excludes** (files/dirs) configured per client in its config file.
- **Multiple folders per client**: hub folders are named; clients map any subset
  to arbitrary local paths. Local layout is per-client; the hub namespace
  (`<folder>/<rel-path>`) is canonical.
- **Bootstrap & join**: a folder need not pre-exist on the hub. The first client
  to sync a folder name creates it implicitly on its first push (bootstrap).
  Discovery (`GET /v1/folders`) exists for *joining* — a second client sees what
  already exists and pulls it down.
- **Resync triggered on connection**: client syncs immediately on start/reconnect;
  remote trigger from the web UI lands instantly.
- **Event-driven, no periodic polling** (clients may be on remote/metered networks):
  changes pushed on filesystem event; inbound updates via long-poll.
- **Low client metadata footprint**: single atomic index file, no database on clients.
- Language: **Go**. Hub: single static binary (no CGO). Clients: **Linux + macOS**.
- **Web dashboard**: monitoring + remote controls (trigger sync, pause, resume).
- **CLI** on the same binary for admin operations.
- Deployment: single static binary, run directly or via systemd.

### Non-goals (YAGNI for v1)

- Windows clients.
- Multi-tenancy, quotas, per-user permissions (simple per-client bearer tokens only).
- Version history / time travel beyond the compaction retention window.
- CRDT/merge semantics — LWW only.
- HA hub.
- Client-side encryption at rest (transport: HTTP on LAN or behind TLS reverse proxy;
  HTTPS support optional via cert files).

## 2. Architecture

```
                ┌─────────────────────────────────────────┐
                │              HUB (source of truth)      │
                │  blobs/  content-addressed file store   │
                │  SQLite: changes (append-only log)      │
                │          head    (derived projection)   │
                │          clients (id/token/cursor/state)│
                │  Web UI + JSON API + remote controls    │
                └────────────▲───────────────▲────────────┘
                 push diffs  │               │  long-poll subscribe
                 (on event)  │               │  (ops + commands)
                ┌────────────┴───┐     ┌─────┴────────────┐
                │  Client A      │     │  Client B        │
                │  fsnotify →    │     │  (Linux/macOS)   │
                │  debounce →    │     │                  │
                │  diff+upload → │     │                  │
                │  apply ops →   │     │                  │
                │  index file    │     │                  │
                └────────────────┘     └──────────────────┘
```

- **Hub** = full replica + append-only change log used for delta delivery.
- **Clients** are stateless w.r.t. each other; all coordination goes through the hub.
- Transport: JSON over HTTP. Auth: per-client bearer token (hub config);
  admin/dashboard token for web UI and admin CLI.

## 3. Hub storage

### 3.1 Blob store

- `data/blobs/<2-hex-prefix>/<full-sha256>` — content-addressed full-file copies.
- Client sends hash first (`HEAD`), uploads only missing blobs (`PUT`), hub verifies
  hash on write. Dedup is automatic; replays are idempotent.

### 3.2 SQLite (hub side)

```sql
-- Append-only change log (delta delivery + audit)
CREATE TABLE changes (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  op         TEXT NOT NULL,          -- put | del
  path       TEXT NOT NULL,          -- hub-relative, normalized
  hash       TEXT,                   -- blob hash; NULL for del
  size       INTEGER,
  mode       INTEGER,                -- unix mode bits (regular file only)
  actor      TEXT NOT NULL,          -- client id
  ts         INTEGER NOT NULL        -- unix millis, server clock
);

-- Derived projection: current state per path (rebuildable from changes)
CREATE TABLE head (
  path       TEXT PRIMARY KEY,
  seq        INTEGER NOT NULL,
  hash       TEXT,                   -- NULL when deleted
  size       INTEGER,
  mode       INTEGER,
  deleted    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE clients (
  id         TEXT PRIMARY KEY,
  token_hash TEXT NOT NULL,
  state      TEXT NOT NULL DEFAULT 'active',  -- active | paused
  last_seen  INTEGER
);

-- Per-client, per-folder watermark (a client may sync several hub folders)
CREATE TABLE client_folders (
  client_id  TEXT NOT NULL,
  folder     TEXT NOT NULL,
  cursor_seq INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (client_id, folder)
);
```

### 3.3 Log compaction (bounds the compile-storm problem)

Trigger: when `changes` row count exceeds threshold (default 10,000), or on demand.

- Collapse to **latest op per path**; delete superseded entries older than the
  retention window (default 30 days).
- Keep tombstones within the retention window so stale clients still learn about deletes.
- **Blob GC**: after compaction, delete blobs no longer referenced by `head` or by
  any retained `changes` row (reference-count sweep).
- Time travel beyond the retention window is lost — accepted; the hub's current copy
  is the truth.

## 4. Client design

### 4.1 Sync loop (event-driven, no periodic polling)

1. **Startup**: for each configured `sync` mapping (hub folder ↔ local path):
   full scan → build diff vs. index → push → pull ops since that folder's cursor →
   apply. Then enter subscribe mode covering all mapped folders.
2. **Watch**: fsnotify on the folder. Events are lossy, so they only *trigger* work;
   correctness comes from the periodic safety-net rescan (default every 10 min) and
   from reconnect resync.
3. **Debounce/settle**: a path is only synced after ~2s of filesystem quiet (or when
   a batch cap is hit). A compile writing hundreds of files produces one op per file
   per batch, not per write.
4. **Push**: upload missing blobs (`HEAD`/`PUT`), then `POST /v1/sync` with the
   diff (adds/mods/dels with hashes + base info).
5. **Subscribe**: `GET /v1/subscribe?cursor=N` long-poll (hub holds up to ~60s,
   returns immediately when ops or commands are available). Apply, checkpoint, re-open.
6. **Remote commands** ride the subscribe response: `trigger_sync`, `pause`, `resume`.
7. **Degraded mode**: if long-poll repeatedly fails (e.g. >5 consecutive errors),
   fall back to periodic sync every 5 min until connectivity returns.
8. **Pause/resume**: a paused client keeps its subscribe open (so it can receive
   `resume`) but stops pushing diffs and applying ops; hub marks it `paused` and
   changes accumulate. `resume` triggers an immediate full catch-up sync.

### 4.2 Apply semantics

- Writes are atomic: temp file in target dir → fsync → `rename()` → fsync dir.
- Deletes applied only from explicit tombstone ops.
- **LWW**: the hub decides. If a client's local copy differs from what the hub
  returns, the client adopts the hub version (hub is authoritative) and the hub has
  already logged the overwrite (see §5.3).
- In-progress files: skip paths matching common temp suffixes as a cheap guard
  (`.tmp`, `.part`, `.swp`, `~`), on top of debounce.

### 4.3 Excludes

- Per-client `client.yaml` list, e.g. `*.log`, `node_modules/`, `.git/`, `build/`.
- Pattern semantics: `*`/`?` glob within a path segment; trailing `/` matches a
  directory and everything under it; patterns match against hub-relative paths.
- Excluded paths are never scanned, hashed, uploaded, or deleted-propagated.

### 4.4 Local state — single index file (low footprint)

- One JSON file `hubsync.index` in the client's data dir:

```json
{ "folders": {
    "projects": { "cursor": 10987,
                  "files": { "rel/path": {"size": 123, "mtime": 1717200000, "hash": "sha256:..."} } },
    "docs":     { "cursor": 42, "files": { } } } }
```

- ~100–150 bytes per file; 10k files ≈ 1.5 MB. No database, no WAL.
- Written atomically: serialize to `hubsync.index.tmp` → fsync → `rename()`.
  Cursor and file map commit **together** (crash-consistency boundary).
- Hash cache: only re-hash when size or mtime changed since last index entry.
- Footprint trade-off: whole index loads into memory at startup; fine for
  personal-scale trees. Interface isolated so SQLite can replace it later if needed.

### 4.5 Bootstrap & join

- **Bootstrap (first client):** the client config declares `folder: <name>` +
  `localPath`. The name may not exist on the hub — the first `POST /v1/sync` for
  that folder creates it implicitly (folder appears in `head`/`changes` as ops
  arrive). No discovery needed; the hub is empty by definition.
- **Join (second+ clients):** `GET /v1/folders` lists existing folders (name,
  entry count, last seq). Client picks one, maps it to a local path, starts with
  an empty index → hub returns `rescanRequired`-style full pull (or the client
  fetches `GET /v1/manifest?folder=<name>` and pulls everything below the cursor
  origin). From then on it syncs normally.
- Hub config *may* pre-declare folders, but it is not required — auto-creation on
  first commit keeps the empty-hub start working with zero hub-side setup.

## 5. Protocol (JSON over HTTP)

All client endpoints require `Authorization: Bearer <client-token>`.

### 5.1 `HEAD /v1/blobs/<hash>`

→ `200` if hub has the blob, `404` otherwise. Client uses this to skip uploads.

### 5.2 `PUT /v1/blobs/<hash>`

Upload content (whole file; request body). Hub verifies the hash matches the URL
and stores atomically (tmp → rename). → `201` or `409` (hash mismatch — client bug).

### 5.3 `POST /v1/sync`

One call **per folder mapping**, each carrying that folder's cursor. Hub paths in
the payload are `<folder>/<rel-path>`.

```json
{ "clientId": "laptop-a",
  "cursorSeq": 10432,
  "adds":  [{"path": "proj/b.txt", "hash": "sha256:11..", "size": 91234, "mode": 420}],
  "mods":  [{"path": "proj/a.txt", "hash": "sha256:cd..", "size": 1024, "mode": 420,
             "baseHash": "sha256:ef.."}],
  "dels":  [{"path": "proj/tmp.log", "expectedHash": "sha256:.."}] }
```

Server behavior (single SQLite transaction):

1. Validate tokens; reject ops whose `<folder>/<rel-path>` doesn't match the
   folder the call is for. Unknown folder names are auto-created on first commit (§4.5).
2. Assign `seq` per op in arrival order; insert into `changes`; update `head`.
3. **LWW + overwrite logging**: if a `mod`/`add` targets a path whose `head` hash
   differs from the client's `baseHash` (or the path was deleted server-side since
   the client's cursor), the incoming op still wins (later arrival), and the hub
   records an `overwrite` event (who replaced whose version, from `changes` history)
   surfaced in the web UI.
4. `dels` with `expectedHash` mismatch → reject that single delete (compare-and-delete),
   return it in `rejected[]` instead of failing the batch.
5. Response:

```json
{ "serverSeq": 11005,
  "ops": [ {"seq": 10433, "op": "put", "path": "...", "hash": "...", "size": 0, "mode": 0},
           {"seq": 10434, "op": "del", "path": "..."} ],
  "rejected": [ ... ],
  "commands": [ {"cmd": "trigger_sync"} ],
  "rescanRequired": false }
```

- `ops` = all changes with `seq > cursorSeq`.
- `rescanRequired: true` when the client's cursor fell behind tombstone retention
  (log compacted past it) — client must do a full manifest comparison instead of replay.
- Ops window is capped (default 5,000); if exceeded, `rescanRequired: true`.

### 5.4 `GET /v1/subscribe`

Long-poll covering **all** the client's mapped folders:
`GET /v1/subscribe?folders=projects:10432,docs:55` (folder:cursor pairs).
Hub holds the request up to ~60s; returns as soon as ops exist for any of those
folders or a command is pending for the client. Response contains per-folder op
lists (shape of `POST /v1/sync`'s, minus `rejected`). Client applies, checkpoints,
re-opens with new cursors.

### 5.5 `GET /v1/folders` (client token)

Discovery **for joining existing folders** (not needed for bootstrap — see §4.5).
Lists folders that already have data on the hub:
`[{"folder": "projects", "entries": 1234, "lastSeq": 11005}, ...]`.
Empty list = nothing synced yet.

### 5.6 `GET /v1/manifest?folder=<name>` (client token)

Returns the hub `head` listing (path, hash, size, mode, deleted) for one folder.
Used for full-rescan comparison when `rescanRequired` is true, and at startup for
a brand-new folder mapping (empty index → pull everything).

### 5.7 Admin endpoints (dashboard/admin token)

### 5.6 Admin endpoints (dashboard/admin token)

- `GET  /v1/admin/clients` — id, state, last_seen, cursor_seq, lag.
- `POST /v1/admin/clients/{id}/commands` `{cmd: trigger_sync|pause|resume}`.
- `GET  /v1/admin/changes?limit=100` — recent log entries incl. overwrite events.
- `GET  /v1/admin/manifest?path=` — hub head listing (for full-rescan comparison).

## 6. Web dashboard

- Served by the hub from `go:embed` (single HTML page, vanilla JS, polls the admin
  JSON API every ~5s). Bearer-token auth (single admin token from hub config).
- Views:
  - **Clients table**: id, state (active/paused/offline by last_seen), last seen,
    cursor lag (`serverSeq - cursor_seq`).
  - **Activity feed**: recent changes + overwrite events (actor, path, op, time).
  - **Controls**: per-client *Trigger sync*, *Pause*, *Resume* buttons.
- No build step, no framework — one embedded HTML file.

## 7. CLI

One binary, subcommands:

```
hubsync hub      --config hub.yaml        # run hub (API + web UI)
hubsync client   --config client.yaml     # run sync agent (foreground/systemd)
hubsync clients  --hub URL --token T      # list clients + status
hubsync sync     <client-id> ...          # trigger sync now
hubsync pause    <client-id>
hubsync resume   <client-id>
hubsync log      --hub URL --token T      # recent changes/overwrites
```

Admin subcommands are thin HTTP clients of the admin API.

## 8. Configuration

`hub.yaml`:

```yaml
listen: ":8384"
dataDir: "./data"
adminToken: "..."            # bearer token for web UI + admin CLI
folders:                     # optional pre-declaration; folders are also
  projects: "/srv/hubsync/projects"   # auto-created on a client's first push
  docs: "/srv/hubsync/docs"
compaction:
  thresholdRows: 10000
  retentionDays: 30
clients:
  - id: laptop-a
    token: "..."
  - id: desktop-b
    token: "..."
tls:                          # optional; else run behind reverse proxy
  cert: ""
  key: ""
```

`client.yaml` — a client syncs any number of hub folders, each mapped to an
arbitrary local path (local layout is the client's choice; the hub never sees it):

```yaml
hub: "https://hub.example.com"   # or http:// for LAN
clientId: laptop-a
token: "..."
sync:
  - folder: projects             # existing name (GET /v1/folders) or a new one —
                                 # a new name is created on this client's first push
    localPath: "/home/user/work/code"
  - folder: docs
    localPath: "/home/user/documents"
exclude:                         # applied per synced folder
  - "*.log"
  - "node_modules/"
  - ".git/"
  - "build/"
poll:
  rescanInterval: "10m"        # safety-net full rescan
  settleDebounce: "2s"
  fallbackInterval: "5m"       # degraded-mode periodic sync
dataDir: "~/.local/state/hubsync"
```

### Path rules

- Hub namespace is canonical: every path is `<folder>/<rel-path>` (e.g.
  `projects/api/main.go`). `head`/`changes` store this prefixed path; blob store
  is folder-agnostic.
- **Local roots are free per client.** Two clients may sync the same hub folder
  to completely different local paths. The hub only ever deals in hub-relative paths.
- **Guard:** within one client, two `sync` entries must not have overlapping
  `localPath` trees (rejected at startup) — otherwise one folder's deletes would
  clobber the other's files locally.
- Excludes match against the hub-relative path (after stripping the folder prefix).

## 9. Error handling & guarantees

- **Hub crash mid-apply**: SQLite transaction rolls back; client retries; hash-verified
  blobs make retries idempotent.
- **Client crash mid-sync**: index (cursor+files) not renamed into place → next run
  redoes the batch safely.
- **Stale client** (cursor behind compaction): `rescanRequired` → full manifest
  comparison via `GET /v1/manifest?folder=<name>` (§5.6) scoped to the client's token.
- **Delete races**: `expectedHash` compare-and-delete rejects stale deletes.
- **Lossy watcher events**: covered by periodic rescan + reconnect resync.
- **Guarantees offered**: total order of changes (server seq); eventual convergence;
  every client ends at the hub's state. **Not offered**: detection-free LWW means a
  losing client's version is silently replaced (logged, but not recoverable beyond
  the retention window).

## 10. Dependencies

- Stdlib: `net/http`, `embed`, `crypto/sha256`, `encoding/json`, `os`, `path/filepath`.
- `github.com/fsnotify/fsnotify` — file watching (Linux inotify / macOS FSEvents).
- `modernc.org/sqlite` — pure-Go SQLite for the hub (no CGO → static binary).
- `gopkg.in/yaml.v3` — config parsing.
- No web framework, no frontend tooling.

## 11. Testing

- **Unit**: exclude matcher (globs, dir suffixes); diff builder (scan vs index);
  compaction (log collapse + blob GC); protocol handlers via `httptest`
  (token rejection, LWW overwrite logging, compare-and-delete rejection,
  rescanRequired triggering).
- **Integration** (temp dirs, real hub + 2 client instances in-process):
  - convergence: edit on A appears on B;
  - delete propagation + tombstone behavior for a client that reconnects late;
  - LWW: simultaneous edits → later arrival wins, overwrite logged, loser adopts hub version;
  - excludes: excluded files never leave the client;
  - reconnect resync: client offline during edits catches up on restart;
  - compaction: log bounded under synthetic churn, blob GC reclaims space.

## 12. Milestones (for the implementation plan)

1. Hub core: blob store, SQLite schema, sync/subscribe endpoints, compaction.
2. Client core: scan/index, watcher+debounce, push/subscribe/apply loop.
3. Admin API + embedded web dashboard.
4. CLI subcommands.
5. Integration test suite + hardening (backoff, rescanRequired path, degraded mode).