package integration

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// 同一份用例可直接复制到分表前的版本。以毫秒记录每次调用，预热、造数、校验和日志不计时。
func TestControlStoreCost(t *testing.T) {
	if os.Getenv("YOMI_SPOT_STATE_COST") != "1" {
		t.Skip("set YOMI_SPOT_STATE_COST=1 with an isolated PostgreSQL database")
	}
	for _, cfg := range []struct {
		kind string
		n    int
	}{{"history", 10}, {"history", 1000}, {"history", 5000}, {"online", 500}, {"online", 5000}} {
		t.Run(fmt.Sprintf("%s-%d", cfg.kind, cfg.n), func(t *testing.T) {
			ctx, db := t.Context(), connect(t)
			binding := pgstate.Config{DB: db, Schema: schema(t, db)}
			check(t, pgstate.Migrate(ctx, binding))
			s, err := pgstate.Open(ctx, binding)
			check(t, err)
			lease, err := s.Acquire(ctx, pool, "cost", 5*time.Minute)
			check(t, err)
			var rev uint64
			var last string
			commit := func(c state.Change) time.Duration {
				c.Lease, c.ExpectedRevision = lease, rev
				last = fmt.Sprintf("change-%08d", rev+1)
				c.CommitID = last
				start := time.Now()
				r, err := s.Commit(ctx, c)
				elapsed := time.Since(start)
				check(t, err)
				if r != rev+1 {
					t.Fatal("wrong revision", r, rev)
				}
				rev = r
				return elapsed
			}
			commit(state.Change{QueueChange: &state.QueueChange{To: "queue", OperationID: "bind"}})
			count := cfg.n
			if cfg.kind == "history" {
				count++
			}
			rows := make([]state.Session, count)
			for i := range rows {
				id := fmt.Sprintf("%026d", i+1)
				w := protocol.WorkerID{Pool: pool, Source: protocol.Resident, ID: "resident"}
				generation := uint64(i + 1)
				if cfg.kind == "online" {
					w.ID += id
					generation = 1
				} else if i < cfg.n {
					rows[i].DepartedAt = time.Unix(1700000000+int64(i), 0).UTC()
				}
				rows[i].ID = protocol.Session{Worker: w, Scope: "queue", Generation: generation, BootID: id, ID: id}
				rows[i].Phase = protocol.Registering
				rows[i].RequestedIntent = protocol.Run
			}
			commit(state.Change{Sessions: rows})
			current := rows[count-1]
			measure := func(op string, run func(int) time.Duration) {
				samples := make([]float64, 21)
				for i := -2; i < len(samples); i++ {
					d := run(i + 3)
					if i >= 0 {
						samples[i] = float64(d) / float64(time.Millisecond)
					}
				}
				raw, _ := json.Marshal(samples)
				slices.Sort(samples)
				t.Logf("COST %s %d %s p50=%.3f p95=%.3f ms=%s", cfg.kind, cfg.n, op, samples[10], samples[19], raw)
			}
			measure("pause", func(i int) time.Duration { return commit(state.Change{Pause: &state.Pause{Claims: i%2 == 1}}) })
			measure("session", func(i int) time.Duration {
				current.CommandVersion = uint64(i)
				return commit(state.Change{Sessions: []state.Session{current}})
			})
			var snap state.Snapshot
			measure("read", func(_ int) time.Duration {
				start := time.Now()
				snap, err = s.Read(ctx, pool)
				elapsed := time.Since(start)
				check(t, err)
				if snap.Revision != rev || snap.LastCommitID != last || !snap.Pause.Claims || len(snap.Sessions) == 0 || snap.Sessions[len(snap.Sessions)-1].CommandVersion != current.CommandVersion {
					t.Fatal("inconsistent read")
				}
				return elapsed
			})
			encoded, err := json.Marshal(snap)
			check(t, err)
			t.Logf("SIZE %s %d sessions=%d bytes=%d", cfg.kind, cfg.n, len(snap.Sessions), len(encoded))
		})
	}
}
