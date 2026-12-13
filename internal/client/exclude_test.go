package client

import "testing"

func TestExcludeMatch(t *testing.T) {
	cases := []struct {
		pattern   string
		relPath   string
		wantMatch bool
	}{
		{"*.log", "a.log", true},
		{"*.log", "dir/a.log", true},
		{"*.log", "a.txt", false},
		{"*.log", "dir/sub/a.log", true},
		{"node_modules/", "node_modules/x.ts", true},
		{"node_modules/", "src/node_modules/x.ts", true},
		{"node_modules/", "nodex/a.ts", false},
		{"node_modules/", "node_modules", false}, // bare name = file, not the dir
		{".git/", ".git/objects/ab/cd", true},
		{"build/", "build/x", true},
		{"build/", "build", false},
		{"src/*.tmp", "src/a.tmp", true},
		{"src/*.tmp", "src/sub/a.tmp", false}, // * does not cross /
		{"src/*.tmp", "other/a.tmp", false},
		// Multi-segment dir patterns prefix-match from the path start.
		{"kodos-merge-2/vm/mnt/", "kodos-merge-2/vm/mnt/proc/770/net/route", true},
		{"kodos-merge-2/vm/mnt/", "kodos-merge-2/vm/mntx/a", false}, // boundary: mnt != mntx
		{"kodos-merge-2/vm/mnt/", "kodos-merge-2/vm/other", false},
		{"kodos-merge-2/vm/mnt/", "nested/kodos-merge-2/vm/mnt/a", false}, // anchored at start
	}
	for _, c := range cases {
		ex := NewExclude([]string{c.pattern})
		if got := ex.Match(c.relPath); got != c.wantMatch {
			t.Errorf("Match(%q) with pattern %q = %v, want %v", c.relPath, c.pattern, got, c.wantMatch)
		}
	}
}

func TestExcludeEmpty(t *testing.T) {
	ex := NewExclude(nil)
	for _, p := range []string{"a.log", "node_modules/x.ts", "build/x"} {
		if ex.Match(p) {
			t.Errorf("empty exclude matched %q", p)
		}
	}
}

func TestExcludeMultiplePatterns(t *testing.T) {
	ex := NewExclude([]string{"*.log", "vendor/", "tmp/*"})
	if !ex.Match("a.log") || !ex.Match("deep/vendor/lib/x.go") || !ex.Match("tmp/123") {
		t.Error("multi-pattern exclude failed")
	}
	if ex.Match("src/main.go") {
		t.Error("src/main.go should not match")
	}
}
