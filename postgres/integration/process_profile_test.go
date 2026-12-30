package integration

import (
	"database/sql"
	"os"
	"testing"
	"time"
)

type loadProfile string

func processProfile(t *testing.T) loadProfile {
	t.Helper()
	p := loadProfile(os.Getenv("YOMI_SPOT_LOAD_PROFILE"))
	switch p {
	case "", "short", "second", "long":
	default:
		t.Fatalf("unsupported YOMI_SPOT_LOAD_PROFILE %q", p)
	}
	return p
}

// 默认短任务分布不变。秒级也保留 5% 的续租样本。长任务按输入固定错峰，
// 每笔跨越多个续租周期，同时小于原排空宽限期。
func (p loadProfile) work(n int) time.Duration {
	if p == "long" {
		return 10*time.Second + time.Duration((int64(n)*7919)%4001)*time.Millisecond
	}
	if n%20 == 1 {
		return 2300 * time.Millisecond
	}
	if p == "second" {
		return time.Second
	}
	return 20 * time.Millisecond
}

func TestProcessLoadProfiles(t *testing.T) {
	for _, p := range []loadProfile{"", "short", "second"} {
		usual := 20 * time.Millisecond
		if p == "second" {
			usual = time.Second
		}
		for n := 1; n <= 100; n++ {
			want := usual
			if n%20 == 1 {
				want = 2300 * time.Millisecond
			}
			if got := p.work(n); got != want {
				t.Fatalf("profile %q task %d: got %v want %v", p, n, got, want)
			}
		}
	}
	seen := make(map[time.Duration]bool)
	for n := 1; n <= 4001; n++ {
		work := loadProfile("long").work(n)
		if work < 10*time.Second || work > 14*time.Second || seen[work] {
			t.Fatalf("long profile task %d: %v", n, work)
		}
		seen[work] = true
	}
}

// 显式开启时只读专用压测库的统计，不重置实例计数。统计覆盖放行到排空，
// 包含控制端和执行端。不在普通集成测试库要求扩展或额外权限。
type processSQL struct {
	calls, hits, reads, temp, wal int64
	ms                            float64
}

func processSQLStats(t *testing.T, db *sql.DB) *processSQL {
	t.Helper()
	if os.Getenv("YOMI_SPOT_LOAD_DB_STATS") != "1" {
		return nil
	}
	var s processSQL
	check(t, db.QueryRowContext(t.Context(), `SELECT sum(calls),sum(shared_blks_hit),
  sum(shared_blks_read),sum(temp_blks_written),sum(wal_bytes),sum(total_exec_time)
  FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
  AND toplevel AND query NOT LIKE '%pg_stat_statements%'`).Scan(&s.calls, &s.hits, &s.reads, &s.temp, &s.wal, &s.ms))
	return &s
}

func (s *processSQL) logDelta(t *testing.T, before *processSQL) {
	t.Helper()
	if s.calls <= before.calls || s.hits < before.hits || s.reads < before.reads || s.temp < before.temp || s.wal < before.wal || s.ms < before.ms {
		t.Fatal("database counters reset during benchmark")
	}
	t.Logf("dbdelta calls=%d hits=%d reads=%d temp=%d wal=%d sql_ms=%.3f", s.calls-before.calls, s.hits-before.hits, s.reads-before.reads, s.temp-before.temp, s.wal-before.wal, s.ms-before.ms)
}
