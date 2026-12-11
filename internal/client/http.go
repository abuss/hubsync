package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"hubsync/internal/hub"
	"hubsync/internal/protocol"
)

// HTTPClient talks to the hub API with bearer-token auth.
type HTTPClient struct {
	BaseURL  string
	ClientID string
	Token    string
	HC       *http.Client
}

func NewHTTPClient(baseURL, clientID, token string) *HTTPClient {
	return &HTTPClient{BaseURL: baseURL, ClientID: clientID, Token: token, HC: &http.Client{}}
}

func (h *HTTPClient) do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, h.BaseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+h.Token)
	return h.HC.Do(req)
}

func apiError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("hub %s: %d %s", resp.Request.URL.Path, resp.StatusCode, bytes.TrimSpace(body))
}

// Sync posts one folder's diff and returns the server's response.
func (h *HTTPClient) Sync(ctx context.Context, req protocol.SyncRequest) (*protocol.SyncResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	resp, err := h.do(ctx, "POST", "/v1/sync", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp)
	}
	var out protocol.SyncResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// MissingBlobs batch-checks which hashes the hub does not store yet.
func (h *HTTPClient) MissingBlobs(ctx context.Context, hashes []string) ([]string, error) {
	body, err := json.Marshal(protocol.BlobsHasRequest{Hashes: hashes})
	if err != nil {
		return nil, err
	}
	resp, err := h.do(ctx, "POST", "/v1/blobs/has", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp)
	}
	var out protocol.BlobsHasResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Missing, nil
}

// PutBlob streams content into the hub under the given hash; 409 = mismatch.
func (h *HTTPClient) PutBlob(ctx context.Context, hash string, r io.Reader) error {
	resp, err := h.do(ctx, "PUT", "/v1/blobs/"+hash, r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return apiError(resp)
	}
	return nil
}

// ErrBlobGone signals a hub row whose blob the hub no longer stores (hub
// data loss). Pull passes skip such ops instead of aborting the folder.
var ErrBlobGone = errors.New("blob missing on hub")

// GetBlob opens the hub's copy of a blob; caller must Close.
func (h *HTTPClient) GetBlob(ctx context.Context, hash string) (io.ReadCloser, error) {
	resp, err := h.do(ctx, "GET", "/v1/blobs/"+hash, nil)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, fmt.Errorf("%w: %s", ErrBlobGone, hash)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, apiError(resp)
	}
	return resp.Body, nil
}

// Subscribe long-polls the hub for ops past each folder's cursor.
func (h *HTTPClient) Subscribe(ctx context.Context, cursors map[string]int64) (*protocol.SyncResponse, error) {
	pairs := make([]string, 0, len(cursors))
	for folder, cursor := range cursors {
		pairs = append(pairs, fmt.Sprintf("%s:%d", folder, cursor))
	}
	resp, err := h.do(ctx, "GET", "/v1/subscribe?folders="+strings.Join(pairs, ","), nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp)
	}
	var out protocol.SyncResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Manifest fetches the hub's full head state for a folder.
func (h *HTTPClient) Manifest(ctx context.Context, folder string) ([]hub.HeadRow, error) {
	resp, err := h.do(ctx, "GET", "/v1/manifest?folder="+folder, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp)
	}
	var rows []hub.HeadRow
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return nil, err
	}
	return rows, nil
}
