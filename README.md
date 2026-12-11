# hubsync

Hub-and-spoke bidirectional directory sync. One central hub is the source of
truth; clients push changes and receive updates. Single static Go binary
(`hubsync`) for both server and client. No CGO, no SQLite on clients.

## Build

```sh
go build -o hubsync ./cmd/hubsync
```

## Hub

`hub.yaml`:

```yaml
listen: ":8384"
dataDir: /var/lib/hubsync
adminToken: change-me        # protects /v1/admin/* and the dashboard

clients:                     # one entry per syncing machine
  - id: laptop
    token: <random-token>
  - id: office
    token: <random-token>

compaction:                  # change-log compaction (optional)
  thresholdRows: 10000
  retentionDays: 30

# tls:                       # optional; enables HTTPS
#   cert: /etc/hubsync/cert.pem
#   key:  /etc/hubsync/key.pem
```

Run it:

```sh
./hubsync hub -config hub.yaml
```

The web dashboard is served at `http://<host>:8384/` — log in with the admin
token. It shows client state/lag, a live activity feed (overwrites
highlighted), and buttons to trigger sync, pause, or resume any client.

## Client

`client.yaml`:

```yaml
hub: https://hub.example.com:8384
clientId: laptop
token: <random-token>        # matches the hub's clients entry

sync:                        # one or more folders
  - folder: proj
    localPath: ~/work/proj

exclude:                     # glob or directory names, matched per path segment
  - "*.tmp"
  - node_modules

poll:                        # all optional
  rescanInterval: 10m        # safety-net full rescan
  settleDebounce: 2s         # quiet period before pushing a burst
  fallbackInterval: 5m       # retry cadence while the hub is unreachable

dataDir: ~/.local/state/hubsync
```

Run it:

```sh
./hubsync client -config client.yaml
```

The client watches its folders (fsnotify, 2s settle), pushes diffs, and
long-polls the hub for remote changes. Deletes propagate. Conflicts are
resolved server-side by last-writer-wins (hub arrival order); the loser adopts
the hub's version and the overwrite is recorded.

## Admin CLI

Against a running hub:

```sh
./hubsync clients --hub URL --admin-token T     # list clients, state, lag
./hubsync sync    --hub URL --admin-token T laptop office   # trigger sync
./hubsync pause   --hub URL --admin-token T laptop
./hubsync resume  --hub URL --admin-token T laptop
./hubsync log     --hub URL --admin-token T --limit 50      # change log
```

## systemd sketch

Hub:

```ini
[Unit]
Description=hubsync hub
After=network.target

[Service]
ExecStart=/usr/local/bin/hubsync hub -config /etc/hubsync/hub.yaml
Restart=on-failure
DynamicUser=yes
StateDirectory=hubsync

[Install]
WantedBy=multi-user.target
```

Client (per user, user-level unit or `systemctl --user`):

```ini
[Unit]
Description=hubsync client
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/hubsync client -config %h/.config/hubsync/client.yaml
Restart=on-failure

[Install]
WantedBy=default.target
```

## Recovery

To restore a folder's files from the hub:

**With a client (easiest).** Point a client config at an empty directory —
bootstrap downloads the whole tree with correct names and modes:

```yaml
clientId: restore          # must be registered in hub.yaml
token: <random-token>
sync:
  - folder: proj           # hub folder to restore
    localPath: ~/restore-here
```

Run `./hubsync client -config restore.yaml`, then remove the `restore` client
from `hub.yaml` so it doesn't push back.

**Directly from the hub disk** (only the `dataDir` available; needs
`sqlite3`). The `head` table maps every live path to its blob; blobs are
plain content-addressed file copies:

```sh
cd <dataDir>
sqlite3 hub.db "SELECT path, hash FROM head WHERE deleted=0;" | while IFS='|' read -r p h; do
  h=${h#sha256:}
  mkdir -p "$(dirname "$p")"
  cp "blobs/${h:0:2}/$h" "$p"
done
```

Paths in `head` already include the `folder/` prefix. Blobs are deduplicated
and only garbage-collected once no live path references them, so every
non-deleted file is recoverable. Older versions of files stay recoverable by
hash from the `changes` and `overwrites` tables until compaction prunes them.

## Docker

A `Dockerfile` ships a static (CGO-free) hub image. Build and run:

```sh
docker build -t hubsync .
docker run -d --name hubsync -p 8384:8384 \
  -v ./hub.yaml:/etc/hubsync/hub.yaml:ro \
  -v hubsync-data:/data \
  hubsync
```

In the containerized config use `listen: ":8384"` and `dataDir: /data` (the
`hubsync-data` volume then holds `hub.db` and `blobs/` durably across
restarts).

Or with the included `docker-compose.yml` (put it next to a `hub.yaml` with
`dataDir: /data`, then `docker compose up -d`) — this is the path for NAS
distros like ZimaOS that run compose apps. If you build the image elsewhere,
transfer it with `docker save`/`docker load` instead of publishing it.

## Tests

```sh
go test ./...        # unit + integration suite
```