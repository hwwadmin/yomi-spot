package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 仅在显式开启的多进程压测使用。按调用开始时间归桶，跨进程用同一宿主时钟。
// 采样不在任务路径额外访问数据库，父进程在故障窗口按秒读取一次授权快照。
type recoveryBin struct {
	Registered, First, Claims, Applied, Shared, Lookup, Canceled, Timeout, BeforeSQL, Slow, Committed int
	Wait, Service                                                                                     time.Duration
}

var recovery = struct {
	sync.Mutex
	enabled bool
	bins    map[int64]recoveryBin
}{enabled: os.Getenv("YOMI_SPOT_LOAD_RECOVERY") == "1", bins: make(map[int64]recoveryBin)}

func recoveryAdd(sec int64, b recoveryBin) {
	recovery.Lock()
	defer recovery.Unlock()
	mergeRecovery(recovery.bins, sec, b)
}

func mergeRecovery(bins map[int64]recoveryBin, sec int64, b recoveryBin) {
	v := bins[sec]
	v.Registered += b.Registered
	v.First += b.First
	v.Claims += b.Claims
	v.Applied += b.Applied
	v.Shared += b.Shared
	v.Lookup += b.Lookup
	v.Canceled += b.Canceled
	v.Timeout += b.Timeout
	v.BeforeSQL += b.BeforeSQL
	v.Slow += b.Slow
	v.Committed += b.Committed
	v.Wait += b.Wait
	v.Service += b.Service
	bins[sec] = v
}

func (m *measuredControl) Register(ctx context.Context, r protocol.Registration) (protocol.Registered, error) {
	v, err := m.Control.Register(ctx, r)
	if recovery.enabled && err == nil && v.Session.Generation > 1 {
		recoveryAdd(time.Now().Unix(), recoveryBin{Registered: 1})
	}
	return v, err
}

// 由 measuredSource.mu 串行化。First 表示换代后首次发起普通领取，包含未成功的调用。
func (s *measuredSource) recoveryClaim(start time.Time, elapsed time.Duration, r task.ClaimRequest, v task.ClaimResult, err error, st pgqueue.ClaimStats) {
	if r.LookupOnly {
		recoveryAdd(start.Unix(), recoveryBin{Lookup: 1})
		return
	}
	b := recoveryBin{Claims: 1, Wait: st.Wait, Service: elapsed - st.Wait}
	if r.Session.Generation > 1 && s.generation != r.Session.Generation {
		s.generation = r.Session.Generation
		b.First++
	}
	if st.Fallback == "shared_quota" {
		b.Shared++
	}
	if errors.Is(err, context.Canceled) {
		b.Canceled++
	}
	if errors.Is(err, context.DeadlineExceeded) {
		b.Timeout++
		if st.Begin == 0 && st.Wait > 0 {
			b.BeforeSQL++
		}
	}
	if st.Wait >= time.Second {
		b.Slow++
	}
	if err == nil && v.Decision == task.Applied && v.Execution != nil {
		b.Applied++
	}
	recoveryAdd(start.Unix(), b)
}

func recoveryDump(t *testing.T) {
	if !recovery.enabled {
		return
	}
	data, err := json.Marshal(recovery.bins)
	check(t, err)
	fmt.Println("recovery_bins", string(data))
}

type recoverySample struct{ Old, Lanes, Grants, Finishing int }

func recoveryProbe(t *testing.T, ctx context.Context, db *sql.DB, schema string) recoverySample {
	var x recoverySample
	check(t, db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM `+schema+`.attempts WHERE active AND data#>>'{Execution,ID,Session,Generation}'='1'),
        (SELECT count(*) FROM `+schema+`.claim_lanes),
        COALESCE(jsonb_array_length(NULLIF(allocation->'Grants','null'::jsonb)),0),
        COALESCE(jsonb_array_length(NULLIF(allocation->'Finishing','null'::jsonb)),0) FROM `+schema+`.control LIMIT 1`).Scan(&x.Old, &x.Lanes, &x.Grants, &x.Finishing))
	return x
}

func logRecovery(t *testing.T, anchor time.Time, bins map[int64]recoveryBin, states map[int64]recoverySample) {
	if !recovery.enabled {
		return
	}
	times := make([]int64, 0, len(bins))
	for sec := range bins {
		times = append(times, sec)
	}
	slices.Sort(times)
	t.Log("recovery columns=offset,registered,first,claims,applied,shared,lookup,canceled,timeout,before_sql,wait_1s,committed,wait_ms,service_ms,old,lanes,grants,finishing")
	for _, sec := range times {
		b := bins[sec]
		x, ok := states[sec]
		if !ok {
			x = recoverySample{-1, -1, -1, -1}
		}
		t.Logf("recovery %d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.3f,%.3f,%d,%d,%d,%d", sec-anchor.Unix(), b.Registered, b.First, b.Claims, b.Applied, b.Shared, b.Lookup, b.Canceled, b.Timeout, b.BeforeSQL, b.Slow, b.Committed, float64(b.Wait)/1e6, float64(b.Service)/1e6, x.Old, x.Lanes, x.Grants, x.Finishing)
	}
}
