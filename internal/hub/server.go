package hub

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"hubsync/internal/protocol"
	"hubsync/internal/web"
)

// ServerConfig configures the HTTP API auth: one admin token plus the
// plaintext tokens of every registered client (id → token).
type ServerConfig struct {
	AdminToken string
	Clients    map[string]string
}

// subscribeHold is how long GET /v1/subscribe waits before returning empty.
const subscribeHold = 60 * time.Second

type ctxKey int

const clientIDKey ctxKey = 0

// Handler builds the hub's HTTP API. It seeds the clients table from cfg so
// last_seen/state updates and commands have rows to touch.
func Handler(e *Engine, cfg ServerConfig) http.Handler {
	for id, token := range cfg.Clients {
		sum := sha256.Sum256([]byte(token))
		e.DB.Exec(`INSERT OR IGNORE INTO clients (id, token_hash) VALUES (?,?)`, id, hex.EncodeToString(sum[:]))
	}

	mux := http.NewServeMux()
	clientAuth := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			id, ok := bearerClient(cfg, r)
			if !ok {
				writeErr(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			next(w, r.WithContext(context.WithValue(r.Context(), clientIDKey, id)))
		}
	}
	adminAuth := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			tok := bearerToken(r)
			if tok == "" || subtle.ConstantTimeCompare([]byte(tok), []byte(cfg.AdminToken)) != 1 {
				writeErr(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			next(w, r)
		}
	}

	mux.HandleFunc("POST /v1/sync", clientAuth(handleSync(e)))
	mux.HandleFunc("HEAD /v1/blobs/{hash}", clientAuth(handleBlobHead(e)))
	mux.HandleFunc("POST /v1/blobs/has", clientAuth(handleBlobsHas(e)))
	mux.HandleFunc("GET /v1/blobs/{hash}", clientAuth(handleBlobGet(e)))
	mux.HandleFunc("PUT /v1/blobs/{hash}", clientAuth(handleBlobPut(e)))
	mux.HandleFunc("GET /v1/subscribe", clientAuth(handleSubscribe(e)))
	mux.HandleFunc("GET /v1/folders", clientAuth(handleFolders(e)))
	mux.HandleFunc("GET /v1/manifest", clientAuth(handleManifest(e)))
	mux.HandleFunc("GET /v1/admin/clients", adminAuth(handleAdminClients(e)))
	mux.HandleFunc("POST /v1/admin/clients/{id}/commands", adminAuth(handleAdminCommand(e)))
	mux.HandleFunc("GET /v1/admin/changes", adminAuth(handleAdminChanges(e)))
	mux.Handle("/", web.Handler(cfg.AdminToken)) // dashboard; API routes are more specific
	return mux
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return ""
	}
	return strings.TrimPrefix(h, "Bearer ")
}

func bearerClient(cfg ServerConfig, r *http.Request) (string, bool) {
	tok := bearerToken(r)
	if tok == "" {
		return "", false
	}
	for id, want := range cfg.Clients {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(want)) == 1 {
			return id, true
		}
	}
	return "", false
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func handleSync(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req protocol.SyncRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "malformed JSON")
			return
		}
		resp, err := e.ApplySync(req)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

func handleBlobHead(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !e.Blobs.Has(r.PathValue("hash")) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func handleBlobsHas(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req protocol.BlobsHasRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "bad json")
			return
		}
		missing := make([]string, 0, len(req.Hashes))
		for _, h := range req.Hashes {
			if !e.Blobs.Has(h) {
				missing = append(missing, h)
			}
		}
		writeJSON(w, http.StatusOK, protocol.BlobsHasResponse{Missing: missing})
	}
}

func handleBlobGet(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rc, err := e.Blobs.Get(r.PathValue("hash"))
		if err != nil {
			writeErr(w, http.StatusNotFound, "blob not found")
			return
		}
		defer rc.Close()
		io.Copy(w, rc)
	}
}

func handleBlobPut(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := e.Blobs.Put(r.Body, r.PathValue("hash")); err != nil {
			if strings.Contains(err.Error(), "hash mismatch") {
				writeErr(w, http.StatusConflict, err.Error())
			} else {
				writeErr(w, http.StatusInternalServerError, err.Error())
			}
			return
		}
		w.WriteHeader(http.StatusCreated)
	}
}

func handleSubscribe(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cursors := map[string]int64{}
		for _, pair := range strings.Split(r.URL.Query().Get("folders"), ",") {
			if pair == "" {
				continue
			}
			folder, cursorStr, found := strings.Cut(pair, ":")
			cursor, err := strconv.ParseInt(cursorStr, 10, 64)
			if !found || err != nil || folder == "" {
				writeErr(w, http.StatusBadRequest, "malformed folders param")
				return
			}
			cursors[folder] = cursor
		}
		clientID, _ := r.Context().Value(clientIDKey).(string)
		resp, err := e.Subscribe(r.Context(), clientID, cursors, subscribeHold)
		if err != nil {
			if r.Context().Err() != nil {
				return // client went away; nothing to write
			}
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

func handleFolders(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		folders, err := e.Folders()
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, folders)
	}
}

func handleManifest(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rows, err := e.Manifest(r.URL.Query().Get("folder"))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, rows)
	}
}

func handleAdminClients(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clients, err := e.Clients()
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, clients)
	}
}

func handleAdminCommand(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Cmd string `json:"cmd"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, "malformed JSON")
			return
		}
		if err := e.IssueCommand(r.PathValue("id"), body.Cmd); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "queued"})
	}
}

func handleAdminChanges(e *Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 || limit > 1000 {
			limit = 100
		}
		rows, err := e.DB.Query(`SELECT seq, op, path, COALESCE(hash,''), COALESCE(size,0), COALESCE(mode,0), actor, ts
			FROM changes ORDER BY seq DESC LIMIT ?`, limit)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer rows.Close()
		out := []ChangeRow{}
		for rows.Next() {
			var c ChangeRow
			if err := rows.Scan(&c.Seq, &c.Op, &c.Path, &c.Hash, &c.Size, &c.Mode, &c.Actor, &c.Ts); err != nil {
				writeErr(w, http.StatusInternalServerError, err.Error())
				return
			}
			out = append(out, c)
		}
		writeJSON(w, http.StatusOK, out)
	}
}
