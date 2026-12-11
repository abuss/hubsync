package client

import (
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"hubsync/internal/config"
)

// floodLimit: once this many raw events pile up, stop waiting for the settle
// window and flush immediately (compile-storm case, spec §4.2).
const floodLimit = 10000

// watchBudget caps how many directories one folder watches. Watching is only
// a latency optimization (the rescan ticker is the safety net), and huge
// trees exhaust OS budgets: fsnotify's kqueue backend on macOS costs one fd
// per watched dir, inotify caps total watches too. Past the cap (or when the
// OS refuses) deeper changes are simply picked up by the next rescan.
const watchBudget = 2000

// watcher turns filesystem events into per-folder onFolder callbacks after
// the settle debounce. fsnotify watches are per-directory, so subdirectories
// created at runtime get watched as soon as they appear.
type watcher struct {
	w        *fsnotify.Watcher
	settle   time.Duration
	onFolder func(folder string)
	roots    map[string]string // entry root → folder name
	mu       sync.Mutex
	dirty    map[string]bool
	timer    *time.Timer
	pending  int
}

func newWatcher(entries []config.SyncEntry, settle time.Duration, onFolder func(string)) (*watcher, error) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	wt := &watcher{
		w: w, settle: settle, onFolder: onFolder,
		roots: map[string]string{}, dirty: map[string]bool{},
	}
	for _, e := range entries {
		wt.roots[e.LocalPath] = e.Folder
		if err := wt.addRecursive(e.LocalPath); err != nil {
			log.Printf("hubsync: watch %s: %v", e.LocalPath, err)
		}
	}
	go wt.loop()
	return wt, nil
}

func (wt *watcher) addRecursive(root string) error {
	added := 0
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // one unreadable dir must not kill the walk
		}
		if d.IsDir() {
			if added >= watchBudget {
				log.Printf("hubsync: watch %s: watch budget %d reached, deeper changes rely on the rescan interval", root, watchBudget)
				return filepath.SkipAll
			}
			if err := wt.w.Add(p); err != nil {
				log.Printf("hubsync: watch %s: %v; further dirs rely on the rescan interval", p, err)
				return filepath.SkipAll
			}
			added++
		}
		return nil
	})
}

func (wt *watcher) loop() {
	for {
		select {
		case ev, ok := <-wt.w.Events:
			if !ok {
				return
			}
			wt.handle(ev)
		case err, ok := <-wt.w.Errors:
			if !ok {
				return
			}
			log.Printf("hubsync: watcher: %v", err)
		}
	}
}

func (wt *watcher) handle(ev fsnotify.Event) {
	if ev.Has(fsnotify.Create) {
		if info, err := os.Stat(ev.Name); err == nil && info.IsDir() {
			if _, ok := wt.roots[ev.Name]; !ok {
				wt.addRecursive(ev.Name)
			}
		}
	}
	folder := wt.folderFor(ev.Name)
	if folder == "" {
		return
	}
	wt.mu.Lock()
	wt.dirty[folder] = true
	wt.pending++
	flood := wt.pending > floodLimit
	if wt.timer != nil {
		wt.timer.Stop()
		wt.timer = nil
	}
	if !flood {
		wt.timer = time.AfterFunc(wt.settle, wt.fire)
	}
	wt.mu.Unlock()
	if flood {
		wt.fire()
	}
}

func (wt *watcher) fire() {
	wt.mu.Lock()
	folders := make([]string, 0, len(wt.dirty))
	for f := range wt.dirty {
		folders = append(folders, f)
	}
	wt.dirty = map[string]bool{}
	wt.pending = 0
	wt.timer = nil
	wt.mu.Unlock()
	for _, f := range folders {
		wt.onFolder(f)
	}
}

func (wt *watcher) folderFor(path string) string {
	for root, folder := range wt.roots {
		if path == root || strings.HasPrefix(path, root+string(filepath.Separator)) {
			return folder
		}
	}
	return ""
}

// Close stops the watcher; the event loop exits when the channels close.
func (wt *watcher) Close() error { return wt.w.Close() }
