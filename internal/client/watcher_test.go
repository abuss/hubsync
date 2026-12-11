package client

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/fsnotify/fsnotify"
)

// The recursive watch must respect a fixed budget and an OS refusal to watch
// more (fd/inotify limits): without that, a huge tree exhausts descriptors
// and the process dies at "too many open files" on its next socket.
func TestWatcherAddRecursiveBudget(t *testing.T) {
	root := t.TempDir()
	for i := range watchBudget + 50 {
		if err := os.MkdirAll(filepath.Join(root, "d", fmt.Sprintf("%04d", i)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	wt := &watcher{w: w, roots: map[string]string{root: "f"}}
	if err := wt.addRecursive(root); err != nil {
		t.Fatalf("addRecursive: %v", err)
	}
	if got := len(w.WatchList()); got != watchBudget {
		t.Fatalf("watched dirs = %d, want cap %d", got, watchBudget)
	}
}
