package hub

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hubsync/internal/protocol"
)

func newTestServer(t *testing.T) (*httptest.Server, *Engine) {
	t.Helper()
	e := newTestEngine(t)
	cfg := ServerConfig{
		AdminToken: "admin-secret",
		Clients:    map[string]string{"c1": "tok-c1", "c2": "tok-c2"},
	}
	srv := httptest.NewServer(Handler(e, cfg))
	t.Cleanup(srv.Close)
	return srv, e
}

func doReq(t *testing.T, method, url, token, body string) *http.Response {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func putBlobViaAPI(t *testing.T, srv *httptest.Server, token, content string) string {
	t.Helper()
	h := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(content)))
	resp := doReq(t, "PUT", srv.URL+"/v1/blobs/"+h, token, content)
	resp.Body.Close()
	if resp.StatusCode != 201 {
		t.Fatalf("PUT blob = %d, want 201", resp.StatusCode)
	}
	return h
}

func TestSyncRequiresToken(t *testing.T) {
	srv, _ := newTestServer(t)
	for _, tok := range []string{"", "wrong-token"} {
		resp := doReq(t, "POST", srv.URL+"/v1/sync", tok, `{"clientId":"c1","folder":"proj"}`)
		resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Errorf("token %q: status = %d, want 401", tok, resp.StatusCode)
		}
	}
}

func TestSyncEndToEnd(t *testing.T) {
	srv, _ := newTestServer(t)
	h := putBlobViaAPI(t, srv, "tok-c1", "file-content")
	body, _ := json.Marshal(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 12, Mode: 0o644}},
	})
	resp := doReq(t, "POST", srv.URL+"/v1/sync", "tok-c1", string(body))
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("sync = %d, want 200", resp.StatusCode)
	}
	var sr protocol.SyncResponse
	json.NewDecoder(resp.Body).Decode(&sr)
	if sr.ServerSeq != 1 || len(sr.Ops) != 1 {
		t.Errorf("response = %+v, want ServerSeq 1 + 1 op", sr)
	}
	// manifest shows the file
	mresp := doReq(t, "GET", srv.URL+"/v1/manifest?folder=proj", "tok-c1", "")
	defer mresp.Body.Close()
	var rows []HeadRow
	json.NewDecoder(mresp.Body).Decode(&rows)
	if len(rows) != 1 || rows[0].Path != "proj/a.txt" {
		t.Errorf("manifest = %+v", rows)
	}
}

func TestBlobPutMismatch(t *testing.T) {
	srv, _ := newTestServer(t)
	fake := "sha256:" + strings.Repeat("0", 64)
	resp := doReq(t, "PUT", srv.URL+"/v1/blobs/"+fake, "tok-c1", "some content")
	resp.Body.Close()
	if resp.StatusCode != 409 {
		t.Errorf("mismatch PUT = %d, want 409", resp.StatusCode)
	}
	head := doReq(t, "HEAD", srv.URL+"/v1/blobs/"+fake, "tok-c1", "")
	head.Body.Close()
	if head.StatusCode != 404 {
		t.Errorf("HEAD after mismatch = %d, want 404", head.StatusCode)
	}
}

func TestBlobRoundTrip(t *testing.T) {
	srv, _ := newTestServer(t)
	h := putBlobViaAPI(t, srv, "tok-c1", "round-trip-me")
	head := doReq(t, "HEAD", srv.URL+"/v1/blobs/"+h, "tok-c1", "")
	head.Body.Close()
	if head.StatusCode != 200 {
		t.Errorf("HEAD = %d, want 200", head.StatusCode)
	}
	get := doReq(t, "GET", srv.URL+"/v1/blobs/"+h, "tok-c1", "")
	defer get.Body.Close()
	got, _ := io.ReadAll(get.Body)
	if !bytes.Equal(got, []byte("round-trip-me")) {
		t.Errorf("GET blob = %q", got)
	}
}

func TestSubscribeParse(t *testing.T) {
	srv, e := newTestServer(t)
	h := putBlob(t, e, "sub-content")
	if _, err := e.ApplySync(protocol.SyncRequest{
		ClientID: "c1", Folder: "proj",
		Adds: []protocol.FileOp{{Path: "a.txt", Hash: h, Size: 11}},
	}); err != nil {
		t.Fatal(err)
	}
	resp := doReq(t, "GET", srv.URL+"/v1/subscribe?folders=proj:0", "tok-c1", "")
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("subscribe = %d", resp.StatusCode)
	}
	var sr protocol.SyncResponse
	json.NewDecoder(resp.Body).Decode(&sr)
	if len(sr.Ops) != 1 || sr.Ops[0].Path != "proj/a.txt" {
		t.Errorf("ops = %+v", sr.Ops)
	}
	// malformed folders param → 400
	bad := doReq(t, "GET", srv.URL+"/v1/subscribe?folders=garbage", "tok-c1", "")
	bad.Body.Close()
	if bad.StatusCode != 400 {
		t.Errorf("malformed folders = %d, want 400", bad.StatusCode)
	}
}

func TestAdminCommand(t *testing.T) {
	srv, _ := newTestServer(t)
	resp := doReq(t, "POST", srv.URL+"/v1/admin/clients/c1/commands", "admin-secret", `{"cmd":"trigger_sync"}`)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("admin command = %d, want 200", resp.StatusCode)
	}
	sub := doReq(t, "GET", srv.URL+"/v1/subscribe?folders=proj:0", "tok-c1", "")
	defer sub.Body.Close()
	var sr protocol.SyncResponse
	json.NewDecoder(sub.Body).Decode(&sr)
	if len(sr.Commands) != 1 || sr.Commands[0].Cmd != "trigger_sync" {
		t.Errorf("commands = %+v, want trigger_sync", sr.Commands)
	}
}

func TestAdminAuth(t *testing.T) {
	srv, _ := newTestServer(t)
	resp := doReq(t, "GET", srv.URL+"/v1/admin/clients", "tok-c1", "")
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Errorf("admin route with client token = %d, want 401", resp.StatusCode)
	}
	ok := doReq(t, "GET", srv.URL+"/v1/admin/clients", "admin-secret", "")
	ok.Body.Close()
	if ok.StatusCode != 200 {
		t.Errorf("admin route with admin token = %d, want 200", ok.StatusCode)
	}
}

func TestBlobsHasBatch(t *testing.T) {
	srv, e := newTestServer(t)
	h1 := putBlob(t, e, "one")
	h2 := putBlob(t, e, "two")
	body := `{"hashes":["` + h1 + `","sha256:missing","` + h2 + `","sha256:gone"]}`
	resp := doReq(t, "POST", srv.URL+"/v1/blobs/has", "tok-c1", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out protocol.BlobsHasResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(out.Missing, ",")
	if got != "sha256:gone,sha256:missing" && got != "sha256:missing,sha256:gone" {
		t.Errorf("missing = %v, want the two absent hashes", out.Missing)
	}
}
