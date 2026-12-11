# Bidirectional Directory Sync Across Computers

## 🧑‍💻 User

I would like to have a system that keep in bidirectional sync directories from different computers, is this possible?

---
## 💻 Software Engineer

## Short answer

Yes — this is a well-understood problem class ("replicated bidirectional file synchronization"), and there are several production-grade tools that do it today. What makes it *hard* isn't the moving of bytes; it's correctly handling **conflicts, deletions, cycles, crash recovery, and unreliable clocks**. So the real question is which existing tool matches your constraints, versus building your own.

---

## 1. Off-the-shelf options (recommended starting point)

| Tool | Model | Best for | Notable caveats |
|---|---|---|---|
| **Syncthing** | Continuous, peer-to-peer, no central server, TLS + encrypted relay | The default answer for "sync dirs between my machines" | Not a backup — deletes propagate. Use its File Versioning + "staging" for safety |
| **Unison** | Batch (run on demand), push/pull, archives both sides, explicit profile | Controlled/scheduled sync, SSH-only networks, fine-grained control via profiles | Requires both ends reachable & same version; two-phase; deletion handling needs care |
| **Resilio Sync** | Proprietary BitTorrent-based, very fast on LAN | Large files, high throughput | Closed source, licensing, folder-share semantics |
| **Mutagen** | Bidirectional, *development-oriented*, ignores/excludes build artifacts, session-based | Syncing source/build trees between dev box and remote (not for "my whole home dir") | Not a general-purpose personal sync tool |
| **rclone `bisync`** | Batch, two-way, any S3/SFTP/remote backend | Cloud-storage-to-cloud or local-to-cloud bidirectional | Requires discipline: `--max-delete`, conflict flags, state files; easy to misuse |
| **Nextcloud / Seafile** | Server-mediated, web UI, versioning, sharing, mobile | You want a central hub + web access + sharing | You must run and back up the server |
| **Git (+ git-annex / git-remote-gcrypt)** | Versioned, merge-based | Text/code/docs where you want history and real 3-way merges | Only for content git can model; not for arbitrary app state |
| **Commercial (Dropbox, OneDrive, SpiderOak, Tresorit)** | Hosted | Zero-ops, easiest UX | Data leaves your control, cost, no LAN-direct in many cases |
| **rsync** | **Unidirectional** | One-way mirror, backups | Two-way rsync (`rsync a b && rsync b a`) is a well-known footgun — no conflict detection, can destroy data |

**My default recommendation for "just make it work":** Syncthing for sync, plus a separate real backup (restic/borg/restic to object storage). Add **Tailscale/ZeroTier/WireGuard** if the machines are on different NATs and you want simple, encrypted, direct connectivity without relays.

```bash
# Typical hardened setup: LAN-direct over a mesh VPN, versioning on
# Syncthing: Folder → File Versioning = "Staggered" or "Trash Can"
#             Ignoring Permissions = true (avoid ACL churn)
#             Max Conflicts kept, Disable Negated Delete Tracking carefully
```

---

## 2. If you want to build it yourself — the hard parts

This is where senior-engineer judgement matters. A naive "watch both sides and copy" implementation will corrupt data. Design points:

### a) Change detection
- Fast path: filesystem events (`inotify` on Linux, `FSEvents` on macOS, `ReadDirectoryChangesW` on Windows; or `fsnotify`). Events are **lossy** — queues overflow, and you miss changes while offline.
- Therefore you *must* also do periodic **full rescan** and reconcile. This is non-negotiable.
- Never trust `mtime` alone (rsync-style heuristics produce false positives/negatives across filesystems, ZIP extracts, FAT→ext4 migrations). Use `(size, mtime)` as a cheap filter and a **content hash** as the truth. Store hashes as you go so you're not re-hashing everything.

### b) State model
Keep a local index (SQLite is ideal), e.g.:

```
files(path, name, type, size, mode, mtime, content_hash,
      last_known_synced_hash,   -- the "merge base" marker
      origin_id,                -- who produced this change
      deleted_at, version)
```

The `last_known_synced_hash` trick is what gives you **three-way comparison**:

```
local  != base and remote == base  → take remote
remote != base and local  == base  → take local
both differ                      → CONFLICT
```

Without a base you're forced into last-writer-wins, which is wrong.

### c) Conflicts
- Prefer **Lamport/vector timestamps or logical sequence numbers** over wall clocks. Machine clocks skew; NTP helps but does not fix a laptop resuming after a week.
- On conflict, don't guess: write `file.conflict-2024-06-01-<node>.ext` (Syncthing's approach) and alert. Optionally 3-way merge if you have content types that merge (text → `diff3`/git merge driver).
- For structured data, consider a **CRDT/OR-Set** model rather than whole-file overwrite — that's how you get true bidirectional merge semantics (this is exactly why tools like Fridge/Syncany exist).

### d) Deletes — the #1 data-loss source
- Propagating deletes between peers means one machine's bad state (failed mount, incomplete scan) wipes the others.
- Mitigations: **tombstones with grace period**, never delete while file is "recently modified locally", soft-delete to a `.trash`/versioned folder, `--max-delete` style circuit breakers, and require quorum/confirmation for bulk deletes.
- Track deletes as first-class events, not as "absence during scan".

### e) Loops and causality
A change made *by* the sync agent must not be re-broadcast. Tag writes with an origin ID / causal ID and suppress echo. Syncthing does this with "file version vectors" / sequence counters per peer.

### f) Atomicity and crash safety
- Write to `tmp` in the same directory → `fsync` file → `rename()` over the target → `fsync` the directory. Never write in place.
- Keep a **write-ahead journal / intent log** so a crash mid-sync is recoverable and idempotent (re-running the sync must converge, not duplicate or corrupt).
- Per-directory locking so two threads don't interleave a create+rename.

### g) Ordering / "sync-then-act"
If a directory feeds a compiler, a database, or an app, syncing files one-by-one gives you torn reads. Solutions: sync into a staging dir and atomically swap the whole tree; or versioned directory snapshots with a pointer; or accept and document eventual consistency.

### h) Cross-platform metadata
Expect to lose or mangle: permissions/ACLs, xattrs, symlinks vs. files, hardlinks, sparse files, case sensitivity (Windows/macOS case-insensitive → `Foo.txt` vs `foo.txt` collision), Unicode normalization (NFC vs NFD), reserved Windows names (`CON`, `aux`), path length limits, filenames illegal on some FS. Decide explicitly: **replicate metadata** or **normalize and ignore**, and document it.

### i) Transfer efficiency
Chunking + content-defined or rolling checksums (rsync/blocksize style) for large files; delta resume; dedup if many machines share the same corpus. Compress per-chunk only if data is incompressible-friendly (don't waste CPU on JPEGs).

### j) Security & topology
- Mutual authentication (mutual TLS with per-device certs, or SSH keys). Syncthing's model — each device gets a long-term keypair and you explicitly accept peers — is the right one.
- Encryption in transit always; consider at-rest encryption on untrusted hosts.
- NAT traversal: mDNS/LAN discovery, then hole-punching, then relay as last resort. **Strongly consider just putting machines on a WireGuard/Tailscale mesh** and skipping the traversal problem entirely — it removes a whole category of fragility.

### k) Observability
Emit metrics: index age, queue depth, per-folder bytes, conflict count, rescan duration, error rate. Silent divergence is the failure mode nobody notices for months. Health-check endpoint per node.

---

## 3. Minimal architecture (if you do build)

```
┌──────────── Node agent (per machine) ────────────┐
│ Watcher (fsnotify) ─┐                            │
│                     ├─→ Event queue ─┐           │
│ Periodic scanner ───┘                ▼           │
│                        Reconciler ← Index (SQLite)│
│                           │            ▲          │
│              ┌────────────┘            │          │
│              ▼                         │          │
│        Transfer engine ────── p2p/TLS ─── peer    │
│        (chunk, hash-verify,                 agent │
│         atomic write, journal)                          │
└───────────────────────────────────────────────────────┘
        Coordination: optional lightweight index exchange /
        gossip for presence; no data goes through it.
```

Realistic effort: a usable v1 (single pair of machines, one folder, hash-based, conflict-file on divergence) is a few hundred to a couple thousand lines. A Syncthing-quality system is years of work by a team — which is the argument for reusing it.

---

## 4. Practical decision guide

- **A few personal machines, no server you want to run, mostly-online** → Syncthing (+ Tailscale if NATs).
- **Machines not always simultaneously online, you want explicit control over each sync** → Unison on a schedule, over SSH.
- **One machine is always on and you want web/remote access + versioning + sharing** → Nextcloud or Seafile.
- **Cloud storage in the middle (S3/Drive/Dropbox) bidirectionally** → `rclone bisync`, carefully, with `--max-delete` and conflict handling.
- **Text/code/docs where you care about history and merging** → Git (with git-annex/LFS for big binaries).
- **Source trees for remote builds** → Mutagen.
- **You need a guaranteed-correct audit trail / compliance** → Don't do bidirectional live sync; do unidirectional replication + versioned object storage (S3 versioning + Object Lock).

---

## 5. Things I'd explicitly avoid

- Two-way `rsync` or `cp -u` scripts as a "sync system".
- Syncing a live database or app state directory (SQLite, maildir under heavy churn, VM images) — use the app's native replication (litestream, PG replication, etc.).
- Syncing over a network filesystem (SMB/NFS) as the *canonical* copy — locking and caching semantics will bite you.
- Treating sync as backup. Sync mirrors mistakes. Keep an independent, versioned, ideally immutable/offline backup.

---

### To give you a sharper recommendation, it'd help to know:
1. How many machines, and which OSes?
2. Is there any always-on host, or is it strictly peer-to-peer?
3. Data volume / file count / typical file size?
4. Do machines go offline for long periods (days)?
5. Is there internet, or air-gapped/LAN-only?
6. Is this personal files, or app/build data that must be machine-readable mid-sync?
7. Must it be open-source/self-hosted for policy reasons?

Tell me those and I'll narrow it to a specific stack plus the exact configuration (or a build spec, if building is the goal).

---
## 🧑‍💻 User

Could be possible use a central source of truth and clientes are keep in sync with the source of truth?

---
## 💻 Software Engineer

## Short answer

Yes — and in many cases a hub ("central source of truth") is the **better** architecture, because it converts several of the hardest distributed problems into simple ones:

| Hard problem in pure P2P | What the hub gives you |
|---|---|
| Clock skew across machines | One authoritative clock / monotonic sequence |
| Cycles & echo (A→B→A) | Star topology is acyclic by construction |
| Conflict resolution | Server can serialize writers, or own the merge |
| "Who deleted it?" / audit | Full history & audit log in one place |
| NAT traversal | One well-known endpoint (DNS + TLS + reverse proxy) |
| Quotas, ACLs, compliance | Centralized policy enforcement |
| Offline clients | Server buffers changes; client reconciles on reconnect |

The cost: the hub is a **single point of failure and a bandwidth bottleneck**, and you now have to operate it.

---

## 1. First, decide *what kind* of "source of truth" you mean

This is the crucial architectural fork, and people often conflate three very different designs.

### Variant A — Server holds an authoritative **replica** (the classic model)
Server keeps a full copy of the tree. Clients push their changes and pull deltas.
- Examples: **Nextcloud, Seafile, Owncloud Infinite Scale, Pydio Cells, Dropbox/OneDrive backend, WebDAV servers, Unison with a hub profile, cvsync**.
- Server-side state: full file index + blobs.
- Simplest mental model, easiest to back up, easiest to reason about.
- Cost: server stores everything; hub must be durable.

### Variant B — Server is only an **index / sequencer / relay** (no full copy)
Server tracks metadata and orders changes, but blobs move peer-to-peer where possible.
- Examples: **Syncthing with a relay + an always-on "master" device**, **Resilio Sync trackers**, BitTorrent-style DHT trackers, "server as matchmaker" designs.
- Great bandwidth efficiency for large files; hub can be tiny/cheap.
- Cost: hub can't serve content when peers are offline; more complex; harder to audit; hub sees metadata (or nothing, if encrypted).

### Variant C — Server holds an **append-only log** (the most elegant for correctness)
The source of truth *is* a durable, immutable, ordered change log. Clients persist a "read watermark" and replay from it.
- Examples: **git (bare remote)**, **event-sourced sync engines**, **CRDT servers**, **S3 with versioning + Object Lock**, Delta Lake/Iceberg-style tables for structured data, **restic/borg repos** (immutable chunks).
- Clients are genuinely idempotent and resumable; you get time-travel and audit for free.
- Cost: log compaction/GC, storage growth, and you must define compaction semantics.

**Rule of thumb:** if you want correctness and auditability → C. If you want the simplest thing to operate → A. If you want to save hub bandwidth → B (or A + P2P bulk transfer as a hybrid).

---

## 2. Existing tools, mapped to the variants

| Variant | Tool | Notes |
|---|---|---|
| A | **Nextcloud** | Most complete: WebDAV, versioning, locking, sharing, quotas, mobile clients, federation. PHP; heavier to run. |
| A | **Seafile** | C/C++ server, block-level dedup sync, very fast, good performance with many files. Commercial features (clusters, AD) are paid. |
| A | **Owncloud Infinite Scale (oCIS)** | Go, single binary, S3-backed, WebDAV + graph API. Modern and light. |
| A | **WebDAV / S3 + a client** | Build-your-own on a mature protocol; see §4. |
| A | **Unison (hub profile)** | Explicit, batch, SSH-only, two-way, great for controlled ops. Server must be reachable & same version. |
| A | **cvsync** | Purpose-built **hub-and-spoke** rsync-style sync with versioning; designed for mirroring repos to many sites. Underrated. |
| A | **csync2 / cfsync** | Distributed *config file* convergence across many nodes (fan-out), not user-file sync. |
| A | **lsyncd / inotify+rsync** | One-way hub→spoke mirroring. Pair with an upload path if you need two-way. |
| B | **Syncthing + relay + always-on device** | Peer-to-peer underneath; you can force everything through one always-on node. But it is *not* an authoritative copy — deletes still propagate. |
| B | **Resilio Sync** | Proprietary tracker/relay model; excellent throughput. |
| C | **git + a bare remote** | Text/code/docs; real 3-way merges, history, branching. Not for arbitrary app state. |
| C | **S3 versioning + rclone** | Cheap durable truth, time travel, lifecycle policies. `rclone bisync` for local↔cloud two-way. |
| C | **restic / borg to a repo** | Dedup, encrypted, immutable snapshots — a backup-shaped source of truth. |
| — | **Windows DFS Replication** | Genuine multi-master hub/RFSM if you're stuck in an Active Directory shop. |

---

## 3. The single biggest simplification you can make

**Partition write ownership.** If you can arrange that each file (or folder/namespace) has **one designated writer**, you eliminate conflicts entirely and the whole problem collapses to reliable one-way replication:

```
/users/alice/**        → alice writes
/shared/incoming/**    → anyone writes, append-only
/shared/config/**      → ops writes only (csync2/Ansible)
```

This is what Nextcloud shares, what team docs conventions do, and what most enterprise designs end up at. Everything else (3-way merges, CRDTs, LWW) is compensating for a concurrency you *chose* to allow. Ask yourself whether the concurrent-write requirement is real or assumed.

If concurrent writes genuinely exist, then pick a conflict policy explicitly and document it:
1. **Server-authoritative LWW** using the *server's* clock (deterministic, simple, loses data silently).
2. **3-way merge** with a merge-base retained on the server (needs base retention + text-mergeable content).
3. **Conflict copies** — server keeps both, flags for human review (Syncthing's model; safest).
4. **CRDT / field-level merge** — true convergence, only practical for structured data you control.

---

## 4. Reference architecture if you build it yourself

```
                    ┌─────────────────────────────┐
                    │      HUB (source of truth)  │
                    │  ┌───────────────────────┐  │
   push/pull  ──────┼─▶│ Change log (append)   │  │
   (HTTPS/gRPC)     │  │ seq, op, path, hash,  │  │
                    │  │ actor, ts, tombstone  │  │
                    │  └───────────┬───────────┘  │
                    │              ▼              │
                    │  ┌───────────────────────┐  │
                    │  │ Blob store (content-  │  │
                    │  │ addressed, dedup,     │  │
                    │  │ versioned)            │  │
                    │  └───────────────────────┘  │
                    │  + Index (path → head blob) │
                    │  + Auth, quotas, audit      │
                    └─────────────────────────────┘
                       ▲            ▲            ▲
                   client A     client B     client C
                  (watermark)  (watermark)  (watermark)
```

### 4.1 Core data model (hub)

```sql
-- Append-only: the source of truth
CREATE TABLE changes (
  seq        INTEGER PRIMARY KEY,        -- monotonic, server-assigned
  op         TEXT NOT NULL,              -- put | mkdir | del | rename | meta
  path       TEXT NOT NULL,
  prev_path  TEXT,                       -- for rename
  blob_id    TEXT,                       -- content hash, NULL for delete
  size       INTEGER,
  mode       INTEGER,
  actor      TEXT NOT NULL,              -- client/device id
  server_ts  INTEGER NOT NULL,           -- authoritative ordering
  base_hash  TEXT,                       -- for 3-way conflict detection
  idempotency_key TEXT UNIQUE
);

-- Current materialized view (derived, rebuildable from `changes`)
CREATE TABLE head (
  path       TEXT PRIMARY KEY,
  seq        INTEGER NOT NULL,
  blob_id    TEXT,
  size       INTEGER, mode INTEGER,
  deleted    BOOLEAN DEFAULT FALSE
);

-- Per-client progress
CREATE TABLE client_state (
  client_id  TEXT, cursor_seq INTEGER, last_seen INTEGER,
  PRIMARY KEY (client_id)
);

-- Content-addressed blobs: dedup + versioning fall out for free
-- blobs(hash PK, size, refcount, created_at)
```

Two important properties: `changes` is **immutable and append-only** (Variant C), and `head` is a **derived, rebuildable projection** — so you can always recover from index corruption by replaying the log. That's a very valuable operational property.

### 4.2 Minimal wire protocol

```http
# 1. Hello / catch-up check
POST /v1/sync/scan
{ "clientId": "laptop-alice",
  "cursorSeq": 10432,
  "folders": [ { "path": "/projects", "rootHash": "sha256:ab12..." } ] }
→
{ "serverSeq": 10987,
  "ops": [ {"seq":10433,"op":"put","path":"/projects/a.txt","blob":"sha256:cd..","size":1024,"baseHash":"sha256:ef.."},
           {"seq":10434,"op":"del","path":"/projects/old.txt","tombstone":true} ],
  "truncated": false,        // true if ops window exceeded → do full rescan
  "conflicts": [ ... ] }     // server could not auto-merge

# 2. Claim upload slots (avoids sending data the server will reject)
POST /v1/sync/upload-tickets
{ "files": [ {"path":"/projects/b.txt","size":91234,"hash":"sha256:11..","baseHash":"sha256:ef.."} ] }
→
{ "tickets": [ {"path":"/projects/b.txt","url":"...","expires":3600,
                "resolution":"accept" | "conflict" | "rejected"} ] }

# 3. Upload content (chunked, resumable)
PUT  /v1/blobs/sha256:11..   (Content-Length, optional Range / multipart)

# 4. Commit — atomic, batched; server assigns seq and applies policy
POST /v1/sync/commit
{ "clientId":"laptop-alice", "cursorSeq":10987,
  "ops":[ {"path":"/projects/b.txt","hash":"sha256:11..","baseHash":"sha256:ef..",
           "idempotencyKey":"laptop-alice:1717200000:b.txt"} ],
  "deletes":[ {"path":"/projects/tmp.log","expectedHash":"sha256:.."} ] }
→
{ "appliedUpTo": 11005, "conflicts":[...], "rejected":[...] }
```

Design notes worth copying:
- **Server assigns `seq`.** Never let clients order themselves. This kills clock skew and cycle problems.
- **Content-addressed blobs.** Dedup, integrity verification, resumable uploads, and instant "already have it" all follow. Client sends the hash first; server says "have it, skip".
- **`baseHash` on every op** gives you 3-way conflict detection without the server needing to store extra history.
- **`idempotencyKey`** makes commits safe to retry — essential after network failures.
- **`expectedHash` on deletes** prevents deleting a file that someone else just changed (compare-and-delete).
- **`truncated: true`** lets you bound response size and force a full rescan instead of building an unbounded delta engine.

### 4.3 Client reconcile loop (pseudo-code)

```python
def sync(client, folder):
    local = index.load(folder)                  # path -> (hash, size, mode, mtime)

    # Phase 1: detect local changes since last sync
    events = watcher.drain()                   # fast path, lossy
    local.scan_changes_since(client.last_local_seq())   # authoritative rescan

    # Phase 2: get server deltas
    resp = api.scan(client.id, client.cursor, folder.root_hash())
    if resp.truncated:
        remote = full_rescan_manifest()        # fall back to hash comparison
    else:
        remote = apply_ops(local, resp.ops)

    # Phase 3: three-way reconcile
    for path in union(local, remote):
        l, r = local.get(path), remote.get(path)
        if l == r:                       continue          # converged
        if r is None or r.deleted:       local.delete(path)
        elif l == r.base:                local.pull(path, r)   # clean take
        elif r == l.base:                api.push(path, l)     # clean push
        else:
            policy.resolve(path, l, r)   # conflict-copy / merge / LWW + alert

    # Phase 4: transfer (dedup, chunked, atomic: tmp → fsync → rename)
    api.upload_missing(hashes_needed)
    api.commit(ops, idempotency_keys)      # atomic; retry-safe
    client.cursor = resp.serverSeq
    index.commit()                          # checkpoint AFTER success
```

Persist the watermark **only after a successful commit** — that's your crash-consistency boundary.

---

## 5. Pitfalls specific to hub designs

1. **Thundering herd on reconnect.** 200 clients coming back online after an outage all request the same 10k-op backlog. Mitigate: jittered backoff, per-client cursors, cap the delta window, serve blobs via CDN/object storage redirects rather than through the hub process.
2. **Tombstone accumulation & GC.** Deletes must be remembered at least as long as the slowest client, or a stale client resurrects deleted files. Keep a grace period (e.g. 30 days), then compact — and *document* that a client offline longer than the grace period may resurrect data. This is a real, unavoidable tradeoff.
3. **Storage blow-up from versioning.** Content-addressed dedup + refcounting + lifecycle rules; otherwise every 1 MB edit of a 10 GB file costs 10 GB.
4. **The hub as a bandwidth choke point.** If several peers are on the same LAN, consider a hybrid: hub sequences and authorizes, peers transfer blobs directly (this is exactly what Resilio and Syncthing-relay do).
5. **Metadata lossiness.** The same cross-platform issues from P2P apply (ACLs, xattrs, case-insensitivity, Unicode NFC/NFD, reserved names, path length). With a hub you can additionally *normalize at the server* — a genuine advantage, since you enforce one canonical form.
6. **Large-file / in-progress files.** Never sync a file being written. Use a `.part`/`.tmp` convention, or sync only after `close()` + settle-time, or use OS-level change notifications of "no longer dirty".
7. **Hub availability.** Clients must degrade gracefully: local read/write always works, changes queue locally, sync resumes later. If you need HA hub: object-storage-backed blobs + log in a replicated DB, or run two hubs behind a VIP with a shared durable log. Never put the mutable filesystem index on NFS.
8. **Security.** TLS everywhere, per-client tokens (rotatable), least-privilege per folder, server-side quotas, rate limiting, and an append-only audit log of who changed what. If the hub is untrusted, add client-side encryption before upload (restic/Seafile-style) — but note you then lose server-side dedup and dedup-by-hash.
9. **Observability.** Per-client lag (`serverSeq - cursorSeq`), queue depth, rescan duration, conflict rate, error rate, hub disk. Alert on lag, because silent divergence is the failure mode nobody notices.

---

## 6. Guarantees you can honestly offer

With a hub, you can provide stronger semantics than P2P:
- **Total order** of all changes (server `seq`) → every client converges to the same state.
- **Monotonic reads per client** — a client never sees a change un-see itself.
- **Server-authoritative conflicts** — deterministic, reproducible outcomes.
- **Audit trail** — "who deleted this, and when" is answerable.

What you still cannot offer: **linearizability with concurrent writers** without locks. If you need "no two clients ever see different states", you need server-side locking (Nextcloud does this) or a lease/fence-token mechanism — and that hurts availability.

---

## 7. My recommendation

| Your situation | Do this |
|---|---|
| Personal/team files, want it working this week | **Nextcloud** or **Seafile** (Variant A, mature, versioning built in) |
| Want one small, modern, S3-backed server | **Owncloud Infinite Scale** or **Seafile** |
| Mirroring a repo out to many sites | **cvsync** or a scheduled `rsync`/`restic` fan-out |
| Config files converging across many nodes | **csync2**, or better: Ansible/Git — don't build a sync engine for config |
| Text/code/docs, want history + real merges | **git** with a bare remote (Variant C) |
| Need immutability, time travel, compliance | **S3 versioning + Object Lock**, or **restic** repo (Variant C) |
| Custom app, you control the data model | Build on **Variant A + content-addressed blobs + server-assigned sequence**, and **partition write ownership** to avoid conflicts |
| Large files, limited hub bandwidth | Hybrid: hub sequences/auth, **P2P blob transfer** (Syncthing/Resilio), or just add Tailscale and go P2P |

---

### To pin this down further, it'd help to know:
1. How many clients, and are they concurrent writers or partitioned by ownership?
2. Is there a machine that's always on, with acceptable disk for a full copy?
3. Total dataset size and file count (10k files vs 10M files is a completely different design).
4. Do you need versioning / time travel / audit?
5. Is the hub trusted (server-side encryption OK), or must data be encrypted client-side?
6. Are clients mostly online, or frequently offline for days?
7. Is this for user documents, or for an application's own state?

Give me those and I'll write up a concrete design — schema, protocol, conflict policy, and an operational runbook — or a specific tool + configuration if buying beats building.
