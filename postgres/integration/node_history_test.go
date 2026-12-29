package integration

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/managementhttp"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

func TestNodeHistoryPagingAndRetention(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	st, err := pgstate.Open(ctx, f.state)
	check(t, err)
	l, err := st.Acquire(ctx, pool, "seed", time.Minute)
	check(t, err)
	c := state.Change{Lease: l}
	for i := range 125 {
		end := time.Now()
		if i < 25 {
			end = end.Add(-48 * time.Hour)
		}
		c.Nodes = append(c.Nodes, state.Node{Owner: provider.Owner{Pool: pool, NodeID: fmt.Sprint(i)}, Phase: state.Ended, EndedAt: end})
	}
	_, err = st.Commit(ctx, c)
	check(t, err)
	check(t, st.Release(ctx, l))
	cfg := pghost.Config{Queue: f.b, State: f.state, Engine: engine.Config{ControllerID: "host"}, Pool: engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "r", Capacity: protocol.Capacity{Slots: 1}}}}}
	e, err := pghost.Start(ctx, cfg)
	check(t, err)
	defer e.Close()
	srv := httptest.NewTLSServer(managementhttp.Handler(e, func(_ *http.Request, op string, id protocol.Pool) bool {
		return id == pool && (op == managementhttp.Inspect || op == managementhttp.NodeHistory)
	}))
	defer srv.Close()
	admin, err := managementhttp.NewClient(srv.URL, srv.Client())
	check(t, err)
	v, err := admin.Inspect(ctx, pool)
	check(t, err)
	if v.EndedNodes != 125 || len(v.Nodes) != 16 || v.Capacity.AllocatedSpotNodes != 0 {
		t.Fatal(len(v.Nodes), v.EndedNodes)
	}
	cursor := ""
	count := 0
	for {
		page, err := admin.NodeHistory(ctx, pool, cursor, 40)
		check(t, err)
		for _, n := range page.Nodes {
			if n.Owner.NodeID != fmt.Sprint(124-count) || n.EndedAt.IsZero() {
				t.Fatal(count, n)
			}
			count++
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if count != 125 {
		t.Fatal(count)
	}
	if _, err = admin.NodeHistory(ctx, pool, "missing", 3); err == nil {
		t.Fatal("accepted stale cursor")
	}
	if _, err = admin.NodeHistory(ctx, pool, "", 101); err == nil {
		t.Fatal("unbounded page")
	}
	check(t, e.Close())
	cfg.Pool.EndedNodeRetention = 24 * time.Hour
	next, err := pghost.Start(ctx, cfg)
	check(t, err)
	defer next.Close()
	f.until(next, "expired history", func(v engine.PoolView) bool { return v.EndedNodes == 100 })
	snap, err := st.Read(ctx, pool)
	check(t, err)
	if len(snap.Nodes) != 100 || snap.Nodes[0].Owner.NodeID != "25" {
		t.Fatal(len(snap.Nodes))
	}
}
