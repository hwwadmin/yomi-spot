// Package controlhttp 提供可挂载到宿主 HTTP 服务的控制通道。认证、监听和 TLS 由宿主配置。
package controlhttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/internal/httpjson"
	"github.com/hwwadmin/yomi-spot/protocol"
)

const maxMessage = httpjson.MaxMessage

var errControl = httpjson.ErrRejected

// 只依赖传输协议，Worker 客户端无需引入调度器。
type endpoint interface {
	Register(context.Context, protocol.Identity, protocol.Registration) (protocol.Registered, error)
	Heartbeat(context.Context, protocol.Identity, protocol.Heartbeat) (protocol.Command, error)
	Leave(context.Context, protocol.Identity, protocol.Departure) error
	ReportDeployment(context.Context, protocol.Identity, deploy.Report) error
}

// Handler 只接收控制消息。请在认证中间件后挂载，identity 必须从已验证的凭据派生身份。
func Handler(control endpoint, identity func(*http.Request) (protocol.Identity, error)) http.Handler {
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
type Client struct{ transport *httpjson.Client }

func NewClient(endpoint string, c *http.Client) (*Client, error) {
	client, err := httpjson.NewClient(endpoint, c)
	if err != nil {
		return nil, err
	}
	return &Client{client}, nil
}
func (c *Client) Register(ctx context.Context, r protocol.Registration) (v protocol.Registered, err error) {
	err = c.transport.Post(ctx, "/register", r, &v)
	return
}
func (c *Client) Heartbeat(ctx context.Context, r protocol.Heartbeat) (v protocol.Command, err error) {
	err = c.transport.Post(ctx, "/heartbeat", r, &v)
	return
}
func (c *Client) Leave(ctx context.Context, d protocol.Departure) error {
	return c.transport.Post(ctx, "/leave", d, &struct{}{})
}
func (c *Client) ReportDeployment(ctx context.Context, d deploy.Report) error {
	return c.transport.Post(ctx, "/deployment", d, &struct{}{})
}
