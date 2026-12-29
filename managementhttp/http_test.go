package managementhttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
)

type capture struct {
	engine.Management
	calls chan engine.RecycleRequest
}

func (m *capture) RequestRecycle(_ context.Context, r engine.RecycleRequest) error {
	m.calls <- r
	return nil
}
func (m *capture) Recycle(_ context.Context, r engine.RecycleRequest) error { m.calls <- r; return nil }

func TestRequireExplicitAuthorizationAndValues(t *testing.T) {
	m := &capture{}
	for _, tc := range []struct {
		path, body string
		allow      Authorize
		want       int
	}{
		{"/inspect", "{}", nil, 403},
		{"/claims", "{}", deny, 400},
		{"/resident-maintenance", `{"Pool":{"Name":"n","Namespace":"ns"},"Paused":true}`, deny, 400},
		{"/resident-maintenance", `{"Pool":{"Name":"n","Namespace":"ns"},"ResidentID":"x","Paused":false}`, deny, 403},
		{"/maintenance", `{"Pool":{"Name":"n","Namespace":"ns"}}`, deny, 400},
		{"/maintenance", `{"Pool":{"Name":"n","Namespace":"ns"},"Paused":true}`, deny, 403},
		{"/node-history", `{"Pool":{"Name":"n","Namespace":"ns"},"Limit":1}`, deny, 403},
		{"/scaling", "{\"Pool\":{\"Name\":\"n\",\"Namespace\":\"ns\"}}", deny, 400},
		{"/claims", "{}{}", deny, 400},
		{"/claims", "{\"Extra\":true}", deny, 400},
		{"/register", "{}", deny, 404},
		{"/inspect", "{\"Name\":\"n\",\"Namespace\":\"ns\"}", deny, 403},
	} {
		w := httptest.NewRecorder()
		Handler(m, tc.allow).ServeHTTP(w, httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Fatal(tc, w.Code)
		}
	}
	if _, err := NewClient("http://example.org", http.DefaultClient); err == nil {
		t.Fatal("accepted plaintext")
	}
}
func deny(*http.Request, string, protocol.Pool) bool { return false }

func TestManagementRecycleTargets(t *testing.T) {
	m := &capture{calls: make(chan engine.RecycleRequest, 2)}
	id := protocol.Pool{Namespace: "test", Name: "exports"}
	s := httptest.NewTLSServer(Handler(m, func(_ *http.Request, op string, p protocol.Pool) bool {
		return p == id && (op == RequestRecycle || op == Recycle)
	}))
	defer s.Close()
	c, err := NewClient(s.URL, s.Client())
	if err != nil {
		t.Fatal(err)
	}
	req := engine.RecycleRequest{Owner: provider.Owner{Pool: id, NodeID: "n", CreateOperationID: "op"}, Instance: protocol.InstanceID{ID: "i", Account: "a", Region: "r", Provider: "p"}}
	for _, fn := range []func(context.Context, engine.RecycleRequest) error{c.RequestRecycle, c.Recycle} {
		if err := fn(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if got := <-m.calls; got != req {
			t.Fatal(got)
		}
	}
	req.Owner.Pool.Name = "other"
	if c.RequestRecycle(t.Context(), req) == nil || len(m.calls) != 0 {
		t.Fatal("authorized foreign pool")
	}
}

type largeView struct {
	engine.Management
	view engine.PoolView
}

func (m *largeView) Inspect(context.Context, protocol.Pool) (engine.PoolView, error) {
	return m.view, nil
}
func TestMetricsDoNotBlockManagement(t *testing.T) {
	id := protocol.Pool{Name: "tasks", Namespace: "test"}
	m := &largeView{view: engine.PoolView{Pool: id, Revision: 4}}
	for range 350 {
		w := engine.WorkerView{}
		for range 16 {
			w.Metrics = append(w.Metrics, protocol.Metric{Name: strings.Repeat("x", 64), Unit: "units", Aggregation: "avg"})
		}
		m.view.Workers = append(m.view.Workers, w)
	}
	s := httptest.NewTLSServer(Handler(m, func(_ *http.Request, op string, p protocol.Pool) bool { return op == Inspect && p == id }))
	defer s.Close()
	c, err := NewClient(s.URL, s.Client())
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.Inspect(t.Context(), id)
	if err != nil || !v.MetricsOmitted || len(v.Workers) != 350 || v.Revision != 4 || len(v.Workers[0].Metrics) > 0 || len(m.view.Workers[0].Metrics) != 16 {
		t.Fatal(err, v.MetricsOmitted, len(v.Workers))
	}
}
