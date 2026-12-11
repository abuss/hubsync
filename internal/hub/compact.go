package hub

import "time"

// CompactConfig bounds log compaction; ThresholdRows <= 0 disables MaybeCompact.
type CompactConfig struct {
	ThresholdRows int
	RetentionDays int
}

// CompactionReport counts what a compaction pass removed.
type CompactionReport struct {
	DeletedChanges int
	DeletedBlobs   int
}

// Compact collapses the change log: rows older than the retention cutoff that
// are not the latest for their path are deleted (latest-per-path always kept),
// then blobs referenced by nothing left are GCed. No-op at or below thresholdRows.
func (e *Engine) Compact(thresholdRows, retentionDays int) (CompactionReport, error) {
	var count int
	if err := e.DB.QueryRow(`SELECT COUNT(*) FROM changes`).Scan(&count); err != nil {
		return CompactionReport{}, err
	}
	if count <= thresholdRows {
		return CompactionReport{}, nil
	}
	cutoff := time.Now().Add(-time.Duration(retentionDays) * 24 * time.Hour).UnixMilli()
	res, err := e.DB.Exec(`DELETE FROM changes WHERE ts <= ? AND seq NOT IN (SELECT MAX(seq) FROM changes GROUP BY path)`, cutoff)
	if err != nil {
		return CompactionReport{}, err
	}
	deletedChanges, _ := res.RowsAffected()
	deletedBlobs, err := e.gcBlobs()
	if err != nil {
		return CompactionReport{int(deletedChanges), 0}, err
	}
	return CompactionReport{int(deletedChanges), deletedBlobs}, nil
}

// MaybeCompact runs Compact when the log has grown past the configured threshold.
func (e *Engine) MaybeCompact() {
	if e.Compaction.ThresholdRows <= 0 {
		return
	}
	var count int
	if err := e.DB.QueryRow(`SELECT COUNT(*) FROM changes`).Scan(&count); err != nil {
		return
	}
	if count <= e.Compaction.ThresholdRows {
		return
	}
	e.Compact(e.Compaction.ThresholdRows, e.Compaction.RetentionDays)
}

// gcBlobs deletes blobs referenced by no remaining change row and no live head row.
func (e *Engine) gcBlobs() (int, error) {
	rows, err := e.DB.Query(`SELECT hash FROM changes WHERE hash IS NOT NULL AND hash != ''
		UNION SELECT hash FROM head WHERE deleted=0 AND hash IS NOT NULL AND hash != ''`)
	if err != nil {
		return 0, err
	}
	refs := map[string]bool{}
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			rows.Close()
			return 0, err
		}
		refs[h] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	hashes, err := e.Blobs.List()
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, h := range hashes {
		if !refs[h] {
			if err := e.Blobs.Delete(h); err != nil {
				return deleted, err
			}
			deleted++
		}
	}
	return deleted, nil
}
