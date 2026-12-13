// Package hub implements the HubSync hub: SQLite storage, the sync engine,
// and the HTTP API.
package hub

import (
	"database/sql"
	"fmt"
	"strings"

	_ "modernc.org/sqlite"
)

type DB struct {
	*sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS changes (
	seq        INTEGER PRIMARY KEY AUTOINCREMENT,
	op         TEXT NOT NULL,
	path       TEXT NOT NULL,
	hash       TEXT,
	size       INTEGER,
	mode       INTEGER,
	mtime      INTEGER,
	actor      TEXT NOT NULL,
	ts         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_changes_path ON changes(path);

CREATE TABLE IF NOT EXISTS head (
	path       TEXT PRIMARY KEY,
	seq        INTEGER NOT NULL,
	hash       TEXT,
	size       INTEGER,
	mode       INTEGER,
	mtime      INTEGER,
	deleted    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS clients (
	id         TEXT PRIMARY KEY,
	token_hash TEXT NOT NULL,
	state      TEXT NOT NULL DEFAULT 'active',
	last_seen  INTEGER
);

CREATE TABLE IF NOT EXISTS client_folders (
	client_id  TEXT NOT NULL,
	folder     TEXT NOT NULL,
	cursor_seq INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (client_id, folder)
);

CREATE TABLE IF NOT EXISTS overwrites (
	seq           INTEGER PRIMARY KEY AUTOINCREMENT,
	ts            INTEGER NOT NULL,
	actor         TEXT NOT NULL,
	path          TEXT NOT NULL,
	replaced_hash TEXT
);

CREATE TABLE IF NOT EXISTS commands (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	client_id  TEXT NOT NULL,
	cmd        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commands_client ON commands(client_id);
`

// OpenDB opens (creating if needed) the hub database and ensures the schema.
func OpenDB(path string) (*DB, error) {
	dsn := fmt.Sprintf("%s?_journal_mode=WAL&_busy_timeout=5000", path)
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	if _, err := sqlDB.Exec(schema); err != nil {
		sqlDB.Close()
		return nil, err
	}
	// The mtime column postdates the first release: upgrade existing
	// databases in place (fresh ones already have it from the schema).
	for _, stmt := range []string{
		`ALTER TABLE changes ADD COLUMN mtime INTEGER`,
		`ALTER TABLE head ADD COLUMN mtime INTEGER`,
	} {
		if _, err := sqlDB.Exec(stmt); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			sqlDB.Close()
			return nil, err
		}
	}
	return &DB{sqlDB}, nil
}

// HeadRow is a row of the head projection.
type HeadRow struct {
	Path    string
	Seq     int64
	Hash    string
	Size    int64
	Mode    uint32
	MTime   int64
	Deleted bool
}

// ChangeRow is a row of the append-only change log.
type ChangeRow struct {
	Seq   int64
	Op    string
	Path  string
	Hash  string
	Size  int64
	Mode  uint32
	MTime int64
	Actor string
	Ts    int64
}
