package main

import (
	"bytes"
	"net/http/httptest"
	"strings"
	"testing"

	"hubsync/internal/blobstore"
	"hubsync/internal/hub"
)

func newTestHub(t *testing.T) (*hub.Engine, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := hub.OpenDB(dir + "/hub.db")
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := blobstore.New(dir + "/blobs")
	if err != nil {
		t.Fatal(err)
	}
	e := hub.NewEngine(db, blobs)
	h := hub.Handler(e, hub.ServerConfig{
		AdminToken: "admin-tok",
		Clients:    map[string]string{"laptop": "tok1"},
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return e, srv.URL
}

func TestWriteClients(t *testing.T) {
	_, url := newTestHub(t)
	var out bytes.Buffer
	if err := writeClients(&out, url, "admin-tok"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "laptop") || !strings.Contains(out.String(), "active") {
		t.Errorf("output = %q, want laptop + active", out.String())
	}
}

func TestIssueCommandsReachHub(t *testing.T) {
	e, url := newTestHub(t)
	var out bytes.Buffer
	if err := issueCommands(&out, url, "admin-tok", "trigger_sync", []string{"laptop"}); err != nil {
		t.Fatal(err)
	}
	var cmd string
	if err := e.DB.QueryRow(`SELECT cmd FROM commands WHERE client_id='laptop'`).Scan(&cmd); err != nil {
		t.Fatalf("command not queued: %v", err)
	}
	if cmd != "trigger_sync" {
		t.Errorf("cmd = %q, want trigger_sync", cmd)
	}
}

func TestWriteLog(t *testing.T) {
	e, url := newTestHub(t)
	if err := e.IssueCommand("laptop", "pause"); err != nil { // seeds the clients row
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := writeLog(&out, url, "admin-tok", 10); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "SEQ") {
		t.Errorf("output = %q, want header row", out.String())
	}
}
