package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "cfg.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadClientValid(t *testing.T) {
	p := writeTemp(t, `
hub: http://localhost:8384
clientId: laptop-a
token: secret
sync:
  - folder: projects
    localPath: /home/user/work
  - folder: docs
    localPath: /home/user/documents
exclude:
  - "*.log"
  - node_modules/
`)
	cfg, err := LoadClient(p)
	if err != nil {
		t.Fatalf("LoadClient: %v", err)
	}
	if cfg.Hub != "http://localhost:8384" || cfg.ClientID != "laptop-a" || cfg.Token != "secret" {
		t.Errorf("basic fields not loaded: %+v", cfg)
	}
	if len(cfg.Sync) != 2 {
		t.Errorf("sync entries = %d, want 2", len(cfg.Sync))
	}
	if cfg.Sync[0].Folder != "projects" || cfg.Sync[0].LocalPath != "/home/user/work" {
		t.Errorf("sync[0] = %+v", cfg.Sync[0])
	}
	if len(cfg.Exclude) != 2 || cfg.Exclude[0] != "*.log" {
		t.Errorf("exclude = %v", cfg.Exclude)
	}
	if cfg.Poll.RescanInterval != "10m" {
		t.Errorf("default RescanInterval = %q, want 10m", cfg.Poll.RescanInterval)
	}
	if cfg.Poll.SettleDebounce != "2s" {
		t.Errorf("default SettleDebounce = %q, want 2s", cfg.Poll.SettleDebounce)
	}
	if cfg.Poll.FallbackInterval != "5m" {
		t.Errorf("default FallbackInterval = %q, want 5m", cfg.Poll.FallbackInterval)
	}
	if cfg.DataDir != "~/.local/state/hubsync" {
		t.Errorf("default DataDir = %q", cfg.DataDir)
	}
}

func TestLoadClientExpandsHome(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip(err)
	}
	p := writeTemp(t, `
hub: http://localhost:8384
clientId: laptop-a
token: secret
sync:
  - folder: proj
    localPath: ~/work/proj
`)
	cfg, err := LoadClient(p)
	if err != nil {
		t.Fatalf("LoadClient: %v", err)
	}
	if cfg.Sync[0].LocalPath != filepath.Join(home, "work/proj") {
		t.Errorf("LocalPath = %q, want %q", cfg.Sync[0].LocalPath, filepath.Join(home, "work/proj"))
	}
}

func TestLoadClientOverlappingLocalPathsRejected(t *testing.T) {
	p := writeTemp(t, `
hub: http://h
clientId: c
token: t
sync:
  - folder: a
    localPath: /home/x/work
  - folder: b
    localPath: /home/x/work/code
`)
	_, err := LoadClient(p)
	if err == nil {
		t.Fatal("expected error for overlapping local paths")
	}
	if !strings.Contains(err.Error(), "overlap") {
		t.Errorf("error = %v, want mention of overlap", err)
	}
}

func TestLoadClientMissingFields(t *testing.T) {
	p := writeTemp(t, "")
	_, err := LoadClient(p)
	if err == nil {
		t.Fatal("expected error for empty config")
	}
}

func TestExpandHome(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home dir")
	}
	if got := ExpandHome("~/x"); got != filepath.Join(home, "x") {
		t.Errorf("ExpandHome(~/x) = %q, want %q", got, filepath.Join(home, "x"))
	}
	if got := ExpandHome("/abs/path"); got != "/abs/path" {
		t.Errorf("ExpandHome(/abs/path) = %q", got)
	}
}

func TestLoadHubDefaults(t *testing.T) {
	p := writeTemp(t, `
dataDir: /srv/hubsync
adminToken: admin-secret
clients:
  - id: laptop-a
    token: tok-a
`)
	cfg, err := LoadHub(p)
	if err != nil {
		t.Fatalf("LoadHub: %v", err)
	}
	if cfg.Listen != ":8384" {
		t.Errorf("default Listen = %q, want :8384", cfg.Listen)
	}
	if cfg.Compaction.ThresholdRows != 10000 {
		t.Errorf("default ThresholdRows = %d, want 10000", cfg.Compaction.ThresholdRows)
	}
	if cfg.Compaction.RetentionDays != 30 {
		t.Errorf("default RetentionDays = %d, want 30", cfg.Compaction.RetentionDays)
	}
	if len(cfg.Clients) != 1 || cfg.Clients[0].ID != "laptop-a" {
		t.Errorf("clients = %+v", cfg.Clients)
	}
}
