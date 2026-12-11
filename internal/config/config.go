// Package config loads and validates hub.yaml / client.yaml configuration.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type CompactionConfig struct {
	ThresholdRows int `yaml:"thresholdRows"` // default 10000
	RetentionDays int `yaml:"retentionDays"` // default 30
}

type HubClient struct {
	ID    string `yaml:"id"`
	Token string `yaml:"token"`
}

type TLSConfig struct {
	Cert string `yaml:"cert"`
	Key  string `yaml:"key"`
}

type HubConfig struct {
	Listen     string            `yaml:"listen"` // default ":8384"
	DataDir    string            `yaml:"dataDir"`
	AdminToken string            `yaml:"adminToken"`
	Folders    map[string]string `yaml:"folders"` // optional pre-declaration
	Compaction CompactionConfig  `yaml:"compaction"`
	Clients    []HubClient       `yaml:"clients"`
	TLS        TLSConfig         `yaml:"tls"`
}

type SyncEntry struct {
	Folder    string `yaml:"folder"`
	LocalPath string `yaml:"localPath"`
}

type PollConfig struct {
	RescanInterval   string `yaml:"rescanInterval"`   // default "10m"
	SettleDebounce   string `yaml:"settleDebounce"`   // default "2s"
	FallbackInterval string `yaml:"fallbackInterval"` // default "5m"
}

type ClientConfig struct {
	Hub      string      `yaml:"hub"`
	ClientID string      `yaml:"clientId"`
	Token    string      `yaml:"token"`
	Sync     []SyncEntry `yaml:"sync"`
	Exclude  []string    `yaml:"exclude"`
	Poll     PollConfig  `yaml:"poll"`
	DataDir  string      `yaml:"dataDir"` // default "~/.local/state/hubsync"
}

// ExpandHome replaces a leading ~ with the user's home directory.
func ExpandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(strings.TrimPrefix(p, "~"), "/"))
		}
	}
	return p
}

func LoadHub(path string) (*HubConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read hub config: %w", err)
	}
	cfg := &HubConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse hub config: %w", err)
	}
	if cfg.Listen == "" {
		cfg.Listen = ":8384"
	}
	if cfg.Compaction.ThresholdRows == 0 {
		cfg.Compaction.ThresholdRows = 10000
	}
	if cfg.Compaction.RetentionDays == 0 {
		cfg.Compaction.RetentionDays = 30
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("hub config: dataDir is required")
	}
	if cfg.AdminToken == "" {
		return nil, fmt.Errorf("hub config: adminToken is required")
	}
	if len(cfg.Clients) == 0 {
		return nil, fmt.Errorf("hub config: at least one client is required")
	}
	seen := map[string]bool{}
	for _, c := range cfg.Clients {
		if c.ID == "" || c.Token == "" {
			return nil, fmt.Errorf("hub config: client entries need both id and token")
		}
		if seen[c.ID] {
			return nil, fmt.Errorf("hub config: duplicate client id %q", c.ID)
		}
		seen[c.ID] = true
	}
	return cfg, nil
}

func LoadClient(path string) (*ClientConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read client config: %w", err)
	}
	cfg := &ClientConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse client config: %w", err)
	}
	if cfg.Hub == "" {
		return nil, fmt.Errorf("client config: hub is required")
	}
	if cfg.ClientID == "" {
		return nil, fmt.Errorf("client config: clientId is required")
	}
	if cfg.Token == "" {
		return nil, fmt.Errorf("client config: token is required")
	}
	if len(cfg.Sync) == 0 {
		return nil, fmt.Errorf("client config: at least one sync entry is required")
	}
	seenFolder := map[string]bool{}
	var seenPath []string
	for i := range cfg.Sync {
		e := &cfg.Sync[i]
		e.LocalPath = ExpandHome(e.LocalPath)
		if e.Folder == "" || e.LocalPath == "" {
			return nil, fmt.Errorf("client config: sync entries need both folder and localPath")
		}
		if seenFolder[e.Folder] {
			return nil, fmt.Errorf("client config: duplicate folder %q", e.Folder)
		}
		seenFolder[e.Folder] = true
		p := cleanAbs(e.LocalPath)
		for _, prev := range seenPath {
			if p == prev || strings.HasPrefix(p, prev+"/") || strings.HasPrefix(prev, p+"/") {
				return nil, fmt.Errorf("client config: sync localPath overlap between %q and %q", prev, p)
			}
		}
		seenPath = append(seenPath, p)
	}
	if cfg.Poll.RescanInterval == "" {
		cfg.Poll.RescanInterval = "10m"
	}
	if cfg.Poll.SettleDebounce == "" {
		cfg.Poll.SettleDebounce = "2s"
	}
	if cfg.Poll.FallbackInterval == "" {
		cfg.Poll.FallbackInterval = "5m"
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "~/.local/state/hubsync"
	}
	for _, kv := range []struct{ name, val string }{
		{"rescanInterval", cfg.Poll.RescanInterval},
		{"settleDebounce", cfg.Poll.SettleDebounce},
		{"fallbackInterval", cfg.Poll.FallbackInterval},
	} {
		if _, err := time.ParseDuration(kv.val); err != nil {
			return nil, fmt.Errorf("client config: %s: %w", kv.name, err)
		}
	}
	return cfg, nil
}

func cleanAbs(p string) string {
	if !filepath.IsAbs(p) {
		if abs, err := filepath.Abs(p); err == nil {
			p = abs
		}
	}
	return filepath.Clean(p)
}
