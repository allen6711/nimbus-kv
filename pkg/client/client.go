// Package client is a thin HTTP wrapper for talking to a Nimbus-KV cluster.
//
// Usage:
//
//	c := client.New("http://localhost:7070")
//	c.Put(ctx, []byte("k"), []byte("v"))
//	v, ok, err := c.Get(ctx, []byte("k"))
package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type Client struct {
	addrs []string
	http  *http.Client
}

// New returns a client that talks to one or more cluster nodes. If multiple
// addresses are given, the client will retry against the next address on
// "misdirected" responses (the node was not the owner of the key).
func New(addrs ...string) *Client {
	return &Client{
		addrs: addrs,
		http:  &http.Client{Timeout: 5 * time.Second},
	}
}

func (c *Client) Put(ctx context.Context, key, value []byte) error {
	return c.try(ctx, http.MethodPut, key, value)
}

func (c *Client) Delete(ctx context.Context, key []byte) error {
	return c.try(ctx, http.MethodDelete, key, nil)
}

func (c *Client) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	for _, addr := range c.addrs {
		u := addr + "/kv/" + url.PathEscape(string(key))
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		resp, err := c.http.Do(req)
		if err != nil {
			continue
		}
		if resp.StatusCode == http.StatusNotFound {
			resp.Body.Close()
			return nil, false, nil
		}
		if resp.StatusCode == http.StatusMisdirectedRequest {
			// Hint header tells us where to go, but we just try the next
			// configured address — simpler than parsing it.
			resp.Body.Close()
			continue
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			return nil, false, fmt.Errorf("get: status %d", resp.StatusCode)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		return body, true, err
	}
	return nil, false, fmt.Errorf("get: no node accepted the request")
}

func (c *Client) try(ctx context.Context, method string, key, value []byte) error {
	var lastErr error
	for _, addr := range c.addrs {
		u := addr + "/kv/" + url.PathEscape(string(key))
		var body io.Reader
		if value != nil {
			body = bytes.NewReader(value)
		}
		req, _ := http.NewRequestWithContext(ctx, method, u, body)
		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusMisdirectedRequest {
			resp.Body.Close()
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			lastErr = fmt.Errorf("%s: status %d", method, resp.StatusCode)
			continue
		}
		return nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("%s: no node accepted the request", method)
	}
	return lastErr
}
