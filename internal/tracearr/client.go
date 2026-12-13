// Package tracearr is a minimal client for the parts of Tracearr's public API
// the gate needs: process health, per-server reachability and active streams.
//
// Endpoints (Tracearr 3.3):
//   - GET /health                                     unauthenticated liveness
//   - GET /api/v2/public/servers                      per-server status up|down|unknown
//   - GET /api/v2/public/streams?server_id=<uuid>     active streams, state playing|paused
//
// The v2 servers endpoint is used rather than v1 /api/v1/public/health because
// v1 reports a server whose health key expired as online ("benefit of doubt"),
// while v2 reports it as unknown and also accounts for live SSE/socket links.
package tracearr

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// StreamState is the state Tracearr reports for an active stream.
type StreamState string

const (
	StatePlaying StreamState = "playing"
	StatePaused  StreamState = "paused"
)

// Server is one row of GET /api/v2/public/servers.
type Server struct {
	ID            string `json:"server_id"`
	Name          string `json:"server_name"`
	Status        string `json:"status"` // up | down | unknown
	Reason        string `json:"reason"`
	Type          string `json:"server_type"`
	Historical    bool   `json:"historical"`
	ActiveStreams int    `json:"active_streams"`
}

// Stream is the subset of an ActiveStream the gate reads.
type Stream struct {
	ID       string      `json:"id"`
	ServerID string      `json:"server_id"`
	State    StreamState `json:"state"`
}

// Client talks to one Tracearr instance.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// Health returns nil when Tracearr's process answers GET /health with 200.
func (c *Client) Health(ctx context.Context) error {
	return c.get(ctx, "/health", nil, false, nil)
}

// Servers returns every configured media server and its reachability.
func (c *Client) Servers(ctx context.Context) ([]Server, error) {
	var out struct {
		Data []Server `json:"data"`
	}
	if err := c.get(ctx, "/api/v2/public/servers", nil, true, &out); err != nil {
		return nil, err
	}
	if out.Data == nil {
		return nil, fmt.Errorf("servers: response has no data array")
	}
	return out.Data, nil
}

// Streams returns the active streams on one server.
func (c *Client) Streams(ctx context.Context, serverID string) ([]Stream, error) {
	var out struct {
		Data []Stream `json:"data"`
	}
	q := url.Values{"server_id": {serverID}}
	if err := c.get(ctx, "/api/v2/public/streams", q, true, &out); err != nil {
		return nil, err
	}
	if out.Data == nil {
		return nil, fmt.Errorf("streams: response has no data array")
	}
	// Belt and braces: never count another server's stream.
	streams := out.Data[:0]
	for _, s := range out.Data {
		if s.ServerID == serverID {
			streams = append(streams, s)
		}
	}
	return streams, nil
}

func (c *Client) get(ctx context.Context, path string, q url.Values, auth bool, out any) error {
	u := strings.TrimSuffix(c.BaseURL, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if auth {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("GET %s: %s: %s", path, resp.Status, strings.TrimSpace(string(body)))
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
		return fmt.Errorf("GET %s: decode: %w", path, err)
	}
	return nil
}
