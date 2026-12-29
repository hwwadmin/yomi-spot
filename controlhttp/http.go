// Package controlhttp 提供可挂载到宿主 HTTP 服务的控制通道。认证、监听和 TLS 由宿主配置。
package controlhttp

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

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
)

const maxMessage = 1 << 20

var errControl = errors.New("control request rejected")

// Handler 只接收控制消息。请在认证中间件后挂载，identity 必须从已验证的凭据派生身份。
func Handler(control engine.Control, identity func(*http.Request) (engine.Identity, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if identity == nil || control == nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		actor, err := identity(r)
		if err != nil || actor.Principal == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxMessage))
		read := func(v any) bool { return dec.Decode(v) == nil && dec.Decode(new(any)) == io.EOF }
		ctx := r.Context()
		var out any = struct{}{}
		err = errControl
		switch r.URL.Path {
		case "/register":
			var x protocol.Registration
			if read(&x) {
				out, err = control.Register(ctx, actor, x)
			}
		case "/heartbeat":
			var x protocol.Heartbeat
			if read(&x) {
				out, err = control.Heartbeat(ctx, actor, x)
			}
		case "/leave":
			var x protocol.Departure
			if read(&x) {
				err = control.Leave(ctx, actor, x)
			}
		case "/deployment":
			var x deploy.Report
			if read(&x) {
				err = control.ReportDeployment(ctx, actor, x)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch {
		case errors.Is(err, protocol.ErrRegisterRequired):
			w.WriteHeader(http.StatusGone)
		case errors.Is(err, protocol.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
			w.WriteHeader(http.StatusServiceUnavailable)
		case err != nil:
			w.WriteHeader(http.StatusConflict)
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
		}
	})
}

// Client 可直接作为 worker.Control。只借用宿主认证客户端，不读取证书或配置。
type Client struct {
	base string
	http *http.Client
}

func NewClient(endpoint string, c *http.Client) (*Client, error) {
	u, err := url.Parse(endpoint)
	if c == nil || err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errControl
	}
	client := *c
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if client.Timeout == 0 {
		client.Timeout = 10 * time.Second
	}
	return &Client{strings.TrimRight(endpoint, "/"), &client}, nil
}
func (c *Client) post(ctx context.Context, path string, in, out any) error {
	data, err := json.Marshal(in)
	if err != nil || len(data) > maxMessage {
		return errControl
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(data))
	if err != nil {
		return errControl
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
		return errControl
	case http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(res.Body, maxMessage+1))
		if err != nil || len(data) > maxMessage || json.Unmarshal(data, out) != nil {
			return protocol.ErrUnavailable
		}
		return nil
	default:
		if res.StatusCode >= 500 || res.StatusCode == 429 {
			return protocol.ErrUnavailable
		}
		return errControl
	}
}
func (c *Client) Register(ctx context.Context, r protocol.Registration) (v protocol.Registered, err error) {
	err = c.post(ctx, "/register", r, &v)
	return
}
func (c *Client) Heartbeat(ctx context.Context, r protocol.Heartbeat) (v protocol.Command, err error) {
	err = c.post(ctx, "/heartbeat", r, &v)
	return
}
func (c *Client) Leave(ctx context.Context, d protocol.Departure) error {
	return c.post(ctx, "/leave", d, &struct{}{})
}
func (c *Client) ReportDeployment(ctx context.Context, d deploy.Report) error {
	return c.post(ctx, "/deployment", d, &struct{}{})
}
