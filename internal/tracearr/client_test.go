package tracearr

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" && r.Header.Get("Authorization") != "Bearer trr_pub_x" {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/v2/public/servers":
			_, _ = w.Write([]byte(`{"data":[{"server_id":"s1","server_name":"Plex","status":"up","reason":null,"server_type":"plex","historical":false,"active_streams":1}],"tracearr_version":"3.3.0"}`))
		case "/api/v2/public/streams":
			if r.URL.Query().Get("server_id") != "s1" {
				t.Errorf("server_id = %q", r.URL.Query().Get("server_id"))
			}
			_, _ = w.Write([]byte(`{"data":[{"id":"a","server_id":"s1","state":"paused"},{"id":"b","server_id":"other","state":"playing"}],"summary":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL + "/", Token: "trr_pub_x"}
	ctx := context.Background()
	if err := c.Health(ctx); err != nil {
		t.Fatal(err)
	}
	servers, err := c.Servers(ctx)
	if err != nil || len(servers) != 1 || servers[0].Status != "up" || servers[0].ID != "s1" {
		t.Fatalf("servers %+v %v", servers, err)
	}
	streams, err := c.Streams(ctx, "s1")
	if err != nil || len(streams) != 1 || streams[0].State != StatePaused {
		t.Fatalf("streams %+v %v", streams, err)
	}

	bad := &Client{BaseURL: srv.URL, Token: "nope"}
	if _, err := bad.Servers(ctx); err == nil {
		t.Fatal("401 not reported")
	}
}

func TestClientMissingData(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"summary":{}}`))
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, Token: "t"}
	if _, err := c.Streams(context.Background(), "s1"); err == nil {
		t.Fatal("a response without data must be an error, not idle")
	}
}
