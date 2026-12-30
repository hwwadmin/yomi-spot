package txqueue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 阻塞在取连接的第一步，直接观察 RunClaim 放行的个数，无需依赖数据库耗时。
type stalledConnector struct{}

func (stalledConnector) Driver() driver.Driver { return nil }
func (stalledConnector) Connect(ctx context.Context) (driver.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestLanePoolAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := sql.OpenDB(stalledConnector{})
		defer pool.Close()
		pool.SetMaxOpenConns(12)
		db := DB{Conn: pool, Parallel: true, Timeout: time.Minute}
		q := protocol.QueueRef{Scope: "mixed"}
		spot := laneKey{queue: q, source: protocol.Spot}
		resident := laneKey{queue: q, source: protocol.Resident}
		lookup := spot
		lookup.lookup = true
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		enqueue := func(key laneKey, n int) context.CancelFunc {
			run, cancel := context.WithCancel(ctx)
			var r task.ClaimRequest
			r.Session.Worker.Source = key.source
			r.LookupOnly = key.lookup
			for range n {
				go func() {
					_, err := db.RunClaim(run, q, r, nil, nil)
					if !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected result: %v", err)
					}
				}()
			}
			synctest.Wait()
			return cancel
		}
		occupied := 0
		check := func(wantSpot, wantResident, wantLookup int) {
			t.Helper()
			synctest.Wait()
			lanes.Lock()
			defer lanes.Unlock()
			for key, want := range map[laneKey]int{spot: wantSpot, resident: wantResident, lookup: wantLookup} {
				g := lanes.byQueue[key]
				if want == 0 && g != nil || want > 0 && (g == nil || g.running != want) {
					got := 0
					if g != nil {
						got = g.running
					}
					t.Errorf("source=%v lookup=%t running=%d want=%d, gate present=%t", key.source, key.lookup, got, want, g != nil)
				}
			}
			s := pool.Stats()
			if s.WaitCount != 0 || s.InUse != occupied+wantSpot+wantResident+wantLookup {
				t.Errorf("unexpected SQL pool pressure: %+v", s)
			}
		}
		// 竞价请求跨过原来的扩容阶梯，空池也不能放大候选竞争。
		first := enqueue(spot, 1)
		second := enqueue(spot, 1)
		cancelSpot := enqueue(spot, 498)
		check(2, 0, 0)
		residentHead := enqueue(resident, 1)
		cancelResidents := enqueue(resident, 9)
		check(2, 1, 0)
		first()
		check(2, 1, 0)
		// 模拟执行、进度等操作占用连接。查证仍有自己的名额。
		busy, free := context.WithCancel(ctx)
		defer free()
		occupied = 5
		for range occupied {
			go func() {
				if _, err := pool.Conn(busy); !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
		}
		synctest.Wait()
		residentHead()
		check(2, 1, 0)
		cancelLookup := enqueue(lookup, 4)
		check(2, 1, 2)
		cancelResidents()
		check(2, 0, 2)
		cancelLookup()
		check(2, 0, 0)
		free()
		occupied = 0
		check(2, 0, 0)
		// 常驻占多数时获得两路，旧竞价许可自然归还。竞价退出后，
		// 常驻可独占普通领取预算，不能被竞价上限限制。
		enqueue(resident, 600)
		check(2, 2, 0)
		second()
		check(1, 2, 0)
		cancelSpot()
		check(0, 3, 0)
		stop()
		check(0, 0, 0)
	})
}

func TestLanePoolIsolationAndFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, other := sql.OpenDB(stalledConnector{}), sql.OpenDB(stalledConnector{})
		defer first.Close()
		defer other.Close()
		first.SetMaxOpenConns(4)
		other.SetMaxOpenConns(12)
		key := laneKey{queue: protocol.QueueRef{Scope: "shared"}, source: protocol.Spot}
		hold := func(pool *sql.DB, k laneKey) func() {
			t.Helper()
			release, err := (DB{Conn: pool}).takeLane(t.Context(), k)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		// 小池单路已满。另一池的常驻来源独立，两个连接池的竞价来源仍共享 FIFO。
		release := hold(first, key)
		defer hold(other, key.peer())()
		defer hold(other, key.peer())()
		queue := func(pool *sql.DB) chan func() {
			entered := make(chan func(), 1)
			go func() {
				done, err := (DB{Conn: pool}).takeLane(t.Context(), key)
				if err != nil {
					t.Error(err)
				}
				entered <- done
			}()
			synctest.Wait()
			return entered
		}
		a, b := queue(first), queue(other)
		if len(a)+len(b) != 0 {
			t.Fatal("small pool overcommitted or FIFO bypassed")
		}
		release()
		synctest.Wait()
		if len(a) != 1 || len(b) != 1 {
			t.Fatal("independent pools failed to progress")
		}
		c := queue(other)
		if len(c) != 0 {
			t.Fatal("opening a second pool bypassed the per-source limit")
		}
		(<-a)()
		(<-b)()
		(<-c)()
	})
}

func TestLaneSharedSpotLimitUnderBacklog(t *testing.T) {
	for _, tc := range []struct {
		name       string
		open, want int
	}{
		{"bounded", 64, 2},
		{"unbounded", 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pools := []*sql.DB{sql.OpenDB(stalledConnector{}), sql.OpenDB(stalledConnector{})}
				for _, pool := range pools {
					defer pool.Close()
					pool.SetMaxOpenConns(tc.open)
				}
				key := laneKey{queue: protocol.QueueRef{Scope: "backlog"}, source: protocol.Spot}
				const requests = 128
				entered := make(chan func(), requests)
				for i := range requests {
					go func() {
						release, err := (DB{Conn: pools[i%2]}).takeLane(t.Context(), key)
						if err != nil {
							t.Error(err)
						}
						entered <- release
					}()
				}
				synctest.Wait()
				if got := len(entered); got != tc.want {
					t.Errorf("two pools admitted %d of %d, want %d", got, requests, tc.want)
				}
				// 另一队列不应排在这 128 人之后。
				other := key
				other.queue.Scope = "independent"
				free, err := (DB{Conn: pools[0]}).takeLane(t.Context(), other)
				if err != nil {
					t.Fatal(err)
				}
				free()
				for range requests {
					if release := <-entered; release != nil {
						release()
					}
				}
				lanes.Lock()
				defer lanes.Unlock()
				if lanes.byQueue[key] != nil || lanes.byQueue[other] != nil {
					t.Fatal("gate retained after drain")
				}
			})
		})
	}
}
