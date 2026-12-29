// Package httpjson 复用两种宿主通道的有界 HTTPS 传输。
package httpjson

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

const MaxMessage = 1 << 20

var ErrRejected = errors.New("control request rejected")

type Client struct {
	base string
	http *http.Client
}

func NewClient(endpoint string, c *http.Client) (*Client, error) {
	u, err := url.Parse(endpoint)
	if c == nil || err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, ErrRejected
	}
	client := *c
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if client.Timeout == 0 {
		client.Timeout = 10 * time.Second
	}
	return &Client{strings.TrimRight(endpoint, "/"), &client}, nil
}
func (c *Client) Post(ctx context.Context, path string, in, out any) error {
	data, err := json.Marshal(in)
	if err != nil || len(data) > MaxMessage {
		return ErrRejected
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(data))
	if err != nil {
		return ErrRejected
	}
	r.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(r)
	if err != nil {
		return protocol.ErrUnavailable
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusGone:
		if path == "/heartbeat" {
			return protocol.ErrRegisterRequired
		}
		return ErrRejected
	case http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(res.Body, MaxMessage+1))
		if err != nil || len(data) > MaxMessage || json.Unmarshal(data, out) != nil {
			return protocol.ErrUnavailable
		}
		return nil
	default:
		if res.StatusCode >= 500 || res.StatusCode == 429 {
			return protocol.ErrUnavailable
		}
		return ErrRejected
	}
}
