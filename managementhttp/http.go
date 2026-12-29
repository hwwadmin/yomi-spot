// Package managementhttp 提供可选的管理通道。宿主独立挂载、鉴权和审计，不与 Worker 入口共享身份。
package managementhttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/httpjson"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// Authorize 按已解码的操作和目标池鉴权。拒绝时不调用引擎。
type Authorize func(*http.Request, string, protocol.Pool) bool

const (
	Inspect                = "inspect"
	NodeHistory            = "node-history"
	SetMaintenance         = "maintenance"
	SetResidentMaintenance = "resident-maintenance"
	Preview                = "preview"
	SetScalingPaused       = "scaling"
	SetClaimsPaused        = "claims"
	SetIntent              = "intent"
	RequestRecycle         = "request-recycle"
	Recycle                = "recycle"
)

type pause struct {
	Pool   protocol.Pool
	Paused *bool
}
type residentPause struct {
	Pool       protocol.Pool
	ResidentID string
	Paused     *bool
}
type history struct {
	Pool   protocol.Pool
	Before string
	Limit  int
}
type command struct {
	Target engine.Target
	Intent protocol.Intent
}

// Handler 仅挂载到受保护的管理路由。可用 http.StripPrefix 指定宿主前缀。
func Handler(m engine.Management, authorize Authorize) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if m == nil || authorize == nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, httpjson.MaxMessage))
		dec.DisallowUnknownFields()
		var id protocol.Pool
		var target *protocol.Pool
		var input any
		var page history
		var p pause
		var resident residentPause
		var cmd command
		var node engine.RecycleRequest
		switch r.URL.Path {
		case "/" + Inspect, "/" + Preview:
			input, target = &id, &id
		case "/" + NodeHistory:
			input, target = &page, &page.Pool
		case "/" + SetScalingPaused, "/" + SetClaimsPaused, "/" + SetMaintenance:
			input, target = &p, &p.Pool
		case "/" + SetResidentMaintenance:
			input, target = &resident, &resident.Pool
		case "/" + SetIntent:
			input, target = &cmd, &cmd.Target.Pool
		case "/" + RequestRecycle, "/" + Recycle:
			input, target = &node, &node.Owner.Pool
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if dec.Decode(input) != nil || dec.Decode(new(any)) != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		op := r.URL.Path[1:]
		id = *target
		if op == SetResidentMaintenance && (resident.ResidentID == "" || resident.Paused == nil) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if id.Name == "" || id.Namespace == "" || (op == SetClaimsPaused || op == SetScalingPaused || op == SetMaintenance) && p.Paused == nil || op == NodeHistory && (page.Limit < 1 || page.Limit > 100) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !authorize(r, op, id) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		ctx := r.Context()
		var out any = struct{}{}
		var err error
		switch op {
		case NodeHistory:
			out, err = m.NodeHistory(ctx, id, page.Before, page.Limit)
		case SetResidentMaintenance:
			err = m.SetResidentMaintenance(ctx, id, resident.ResidentID, *resident.Paused)
		case SetMaintenance:
			err = m.SetMaintenance(ctx, id, *p.Paused)
		case Inspect:
			out, err = m.Inspect(ctx, id)
		case Preview:
			out, err = m.Preview(ctx, id)
		case SetScalingPaused:
			err = m.SetScalingPaused(ctx, id, *p.Paused)
		case SetClaimsPaused:
			err = m.SetClaimsPaused(ctx, id, *p.Paused)
		case SetIntent:
			err = m.SetIntent(ctx, cmd.Target, cmd.Intent)
		case RequestRecycle:
			err = m.RequestRecycle(ctx, node)
		case Recycle:
			err = m.Recycle(ctx, node)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, protocol.ErrUnavailable) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusConflict)
			return
		}
		data, err := json.Marshal(out)
		if v, ok := out.(engine.PoolView); ok && len(data) > httpjson.MaxMessage {
			v.MetricsOmitted = true
			v.Workers = slices.Clone(v.Workers)
			for i := range v.Workers {
				v.Workers[i].Metrics = nil
			}
			data, err = json.Marshal(v)
		}
		if err != nil || len(data) > httpjson.MaxMessage {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	})
}

// Client 可直接作为 engine.Management，连接和认证由宿主提供。
type Client struct{ transport *httpjson.Client }

var _ engine.Management = (*Client)(nil)

func NewClient(endpoint string, c *http.Client) (*Client, error) {
	client, err := httpjson.NewClient(endpoint, c)
	if err != nil {
		return nil, err
	}
	return &Client{client}, nil
}

func (c *Client) Inspect(ctx context.Context, id protocol.Pool) (v engine.PoolView, err error) {
	err = c.transport.Post(ctx, "/"+Inspect, id, &v)
	return
}
func (c *Client) Preview(ctx context.Context, id protocol.Pool) (v engine.Plan, err error) {
	err = c.transport.Post(ctx, "/"+Preview, id, &v)
	return
}
func (c *Client) SetScalingPaused(ctx context.Context, id protocol.Pool, b bool) error {
	return c.transport.Post(ctx, "/"+SetScalingPaused, pause{id, &b}, &struct{}{})
}
func (c *Client) SetClaimsPaused(ctx context.Context, id protocol.Pool, b bool) error {
	return c.transport.Post(ctx, "/"+SetClaimsPaused, pause{id, &b}, &struct{}{})
}
func (c *Client) SetIntent(ctx context.Context, t engine.Target, i protocol.Intent) error {
	return c.transport.Post(ctx, "/"+SetIntent, command{t, i}, &struct{}{})
}
func (c *Client) RequestRecycle(ctx context.Context, r engine.RecycleRequest) error {
	return c.transport.Post(ctx, "/"+RequestRecycle, r, &struct{}{})
}
func (c *Client) Recycle(ctx context.Context, r engine.RecycleRequest) error {
	return c.transport.Post(ctx, "/"+Recycle, r, &struct{}{})
}

func (c *Client) SetResidentMaintenance(ctx context.Context, id protocol.Pool, worker string, b bool) error {
	return c.transport.Post(ctx, "/"+SetResidentMaintenance, residentPause{id, worker, &b}, &struct{}{})
}
func (c *Client) SetMaintenance(ctx context.Context, id protocol.Pool, b bool) error {
	return c.transport.Post(ctx, "/"+SetMaintenance, pause{id, &b}, &struct{}{})
}
func (c *Client) NodeHistory(ctx context.Context, id protocol.Pool, before string, limit int) (v engine.NodePage, err error) {
	err = c.transport.Post(ctx, "/"+NodeHistory, history{id, before, limit}, &v)
	return
}
