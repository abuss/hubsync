// Package protocol holds the wire types shared by hub and client.
package protocol

// FileOp is a file add or modification. Request paths are folder-relative.
type FileOp struct {
	Path     string `json:"path"`
	Hash     string `json:"hash"`
	Size     int64  `json:"size"`
	Mode     uint32 `json:"mode"`
	MTime    int64  `json:"mtime,omitempty"`
	BaseHash string `json:"baseHash,omitempty"`
}

// DelOp is a delete with compare-and-delete semantics.
type DelOp struct {
	Path         string `json:"path"`
	ExpectedHash string `json:"expectedHash"`
}

// BlobsHasRequest asks which of a batch of content hashes the hub lacks;
// BlobsHasResponse answers with the missing subset.
type BlobsHasRequest struct {
	Hashes []string `json:"hashes"`
}

type BlobsHasResponse struct {
	Missing []string `json:"missing"`
}

// SyncRequest is one client's diff for one folder.
type SyncRequest struct {
	ClientID  string   `json:"clientId"`
	Folder    string   `json:"folder"`
	CursorSeq int64    `json:"cursorSeq"`
	Adds      []FileOp `json:"adds"`
	Mods      []FileOp `json:"mods"`
	Dels      []DelOp  `json:"dels"`
}

// Op is a change-log entry as delivered to clients. Path is the full hub path.
type Op struct {
	Seq   int64  `json:"seq"`
	Op    string `json:"op"` // put | del
	Path  string `json:"path"`
	Hash  string `json:"hash,omitempty"`
	Size  int64  `json:"size"`
	Mode  uint32 `json:"mode"`
	MTime int64  `json:"mtime,omitempty"`
}

// Command is a server→client control message.
type Command struct {
	Cmd string `json:"cmd"` // trigger_sync | pause | resume
}

// Rejected is an op the hub refused; the rest of the batch still applied.
type Rejected struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// SyncResponse carries changes since the client's cursor plus commands.
type SyncResponse struct {
	ServerSeq      int64      `json:"serverSeq"`
	Ops            []Op       `json:"ops"`
	Rejected       []Rejected `json:"rejected,omitempty"`
	Commands       []Command  `json:"commands,omitempty"`
	RescanRequired bool       `json:"rescanRequired"`
}
