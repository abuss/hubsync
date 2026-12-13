package client

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"hubsync/internal/protocol"
)

// Scanner walks a folder root, applies excludes and the index cache, and
// builds the add/mod/del diff for one sync push.
type Scanner struct {
	Ex *Exclude

	// OnAddChunk, if set, receives full add batches during the walk so the
	// caller can upload and commit content while hashing continues; flushed
	// batches are not returned by Scan, only the remainder.
	OnAddChunk func([]protocol.FileOp) error

	guardSkipped []string
}

// GuardSkipped returns the paths skipped by the in-progress guard on the last
// Scan; callers schedule a re-check once the guard window has passed.
func (sc *Scanner) GuardSkipped() []string { return sc.guardSkipped }

// inProgressGuard skips files modified within the last second (spec §4.2):
// half-written files are picked up by the next pass.
const inProgressGuard = time.Second

var tempSuffixes = []string{".tmp", ".part", ".swp", "~"}

func isTempName(name string) bool {
	for _, s := range tempSuffixes {
		if strings.HasSuffix(name, s) {
			return true
		}
	}
	return false
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", h.Sum(nil)), nil
}

// unreadableOK reports permission/gone errors on individual entries: rootfs
// and backup trees contain files no ordinary user can read, and one such
// file must not abort the whole folder pass.
func unreadableOK(err error) bool {
	return errors.Is(err, fs.ErrPermission) || errors.Is(err, fs.ErrNotExist)
}

// Scan walks root and returns the diff against st, updating st.Files in place
// (st.Cursor is untouched). Unchanged files (same size+mtime) reuse the cached
// hash without re-reading. Symlinks and non-regular files are skipped.
func (sc *Scanner) Scan(root string, st *FolderState) (adds, mods []protocol.FileOp, dels []protocol.DelOp, err error) {
	seen := map[string]FileEntry{}
	sc.guardSkipped = nil
	cutoff := time.Now().Add(-inProgressGuard).Unix()
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if unreadableOK(err) {
				log.Printf("hubsync: skip unreadable %s: %v", p, err)
				return nil // WalkDir won't descend into an errored dir
			}
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if sc.Ex != nil && sc.Ex.Match(rel+"/") {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if isTempName(d.Name()) {
			return nil
		}
		if sc.Ex != nil && sc.Ex.Match(rel) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		mtime := info.ModTime().Unix()
		if mtime > cutoff {
			sc.guardSkipped = append(sc.guardSkipped, rel)
			// In-progress: unknown this pass. Keep any previous index entry so
			// the del pass doesn't mistake "not seen yet" for "deleted".
			if prev, ok := st.Files[rel]; ok {
				seen[rel] = prev
			}
			return nil
		}
		entry := FileEntry{Size: info.Size(), MTime: mtime}
		mode := uint32(info.Mode().Perm())
		entry.Mode = mode
		prev, hadPrev := st.Files[rel]
		if hadPrev && prev.Size == entry.Size && prev.MTime == entry.MTime {
			entry.Hash = prev.Hash // cache hit, no re-read
			if prev.Mode != 0 && prev.Mode != mode {
				// chmod-only change: same content, new mode — push a mod so
				// the mode propagates; receivers apply it without re-downloading.
				// prev.Mode == 0 (index predates mode tracking) seeds silently.
				mods = append(mods, protocol.FileOp{Path: rel, Hash: prev.Hash, Size: entry.Size, Mode: mode, MTime: mtime, BaseHash: prev.Hash})
			}
			seen[rel] = entry
			return nil
		}
		if entry.Hash, err = hashFile(p); err != nil {
			if unreadableOK(err) {
				log.Printf("hubsync: skip unreadable %s: %v", rel, err)
				seen[rel] = FileEntry{Size: entry.Size, MTime: entry.MTime} // keep, don't del
				return nil
			}
			return err
		}
		seen[rel] = entry
		switch {
		case !hadPrev:
			adds = append(adds, protocol.FileOp{Path: rel, Hash: entry.Hash, Size: entry.Size, Mode: mode, MTime: mtime})
			if sc.OnAddChunk != nil && len(adds) >= pushChunk {
				if err := sc.OnAddChunk(adds); err != nil {
					return err
				}
				adds = nil
			}
		case prev.Hash != entry.Hash:
			mods = append(mods, protocol.FileOp{Path: rel, Hash: entry.Hash, Size: entry.Size, Mode: mode, MTime: mtime, BaseHash: prev.Hash})
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	for rel, prev := range st.Files {
		if _, ok := seen[rel]; !ok {
			dels = append(dels, protocol.DelOp{Path: rel, ExpectedHash: prev.Hash})
		}
	}
	st.Files = seen
	return adds, mods, dels, nil
}
