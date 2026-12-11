package client

import (
	"path"
	"strings"
)

// Exclude matches folder-relative paths against user-configured exclusion
// patterns. Classification (done once in NewExclude):
//
//   - no "/"                → basename glob, matched against every path segment
//   - trailing "/"          → directory pattern: single-segment names match at
//     any depth; multi-segment names prefix-match
//   - otherwise with "/"    → full-path glob via path.Match (* never crosses /)
type Exclude struct {
	basenames []string
	dirs      []string
	prefixes  []string
	globs     []string
}

func NewExclude(patterns []string) *Exclude {
	ex := &Exclude{}
	for _, p := range patterns {
		switch {
		case strings.HasSuffix(p, "/"):
			d := strings.TrimSuffix(p, "/")
			if strings.Contains(d, "/") {
				ex.prefixes = append(ex.prefixes, d)
			} else {
				ex.dirs = append(ex.dirs, d)
			}
		case !strings.Contains(p, "/"):
			ex.basenames = append(ex.basenames, p)
		default:
			ex.globs = append(ex.globs, p)
		}
	}
	return ex
}

// Match reports whether relPath (folder-relative, slash-separated) is excluded.
func (ex *Exclude) Match(relPath string) bool {
	if ex == nil || relPath == "" {
		return false
	}
	for _, b := range ex.basenames {
		for _, seg := range strings.Split(relPath, "/") {
			if ok, err := path.Match(b, seg); err == nil && ok {
				return true
			}
		}
	}
	segments := strings.Split(relPath, "/")
	for _, d := range ex.dirs {
		// A dir pattern matches files *under* the directory at any depth,
		// never a file that merely carries the directory's name.
		for i, seg := range segments {
			if seg == d && i < len(segments)-1 {
				return true
			}
		}
	}
	for _, p := range ex.prefixes {
		if strings.HasPrefix(relPath, p+"/") {
			return true
		}
	}
	for _, g := range ex.globs {
		if ok, err := path.Match(g, relPath); err == nil && ok {
			return true
		}
	}
	return false
}
