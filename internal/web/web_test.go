package web

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPageServes(t *testing.T) {
	srv := httptest.NewServer(Handler("secret"))
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	s := string(body)
	for _, want := range []string{"<table", "clients-table", "activity", "/v1/admin/clients", "trigger_sync"} {
		if !strings.Contains(s, want) {
			t.Errorf("page missing %q", want)
		}
	}
}

func TestNoExternalAssets(t *testing.T) {
	srv := httptest.NewServer(Handler("secret"))
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	s := string(body)
	for _, bad := range []string{"http://", "https://", "cdn.", "googleapis"} {
		if strings.Contains(s, bad) {
			t.Errorf("page references external asset %q", bad)
		}
	}
}
