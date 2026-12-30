package txqueue

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Job 是两类入口共用的持久运行事实。业务表不复制输入和输出。
type Job struct {
	Weight int64
	TaskRecord
	Route                                protocol.Route
	Version, DedupKey, InputID, ActiveID string
	Priority, Attempts                   int
	ReadyAt, Deadline, UpdatedAt         time.Time
	ResultUntil, DedupUntil              time.Time
	ResultRetention, DedupRetention      time.Duration
	MaxOutputBytes                       int64
	Cancel                               bool
	Progress                             *task.Progress
}

func (t *Tx) Job(ctx context.Context, id string) (Job, error) {
	var j Job
	if v := t.locked; v != nil && v.id.TaskID == id && v.job != nil {
		raw := v.job
		v.job = nil
		err := json.Unmarshal(raw, &j)
		return j, err
	}
	var b []byte
	query := "SELECT data FROM " + t.Schema + ".jobs WHERE pool=$1 AND task_id=$2"
	if t.writing {
		query += " FOR UPDATE"
	}
	err := t.QueryRowContext(ctx, query, t.Key, id).Scan(&b)
	if err == nil {
		err = json.Unmarshal(b, &j)
	}
	return j, err
}

func (t *Tx) SaveJob(ctx context.Context, j Job) error {
	j.UpdatedAt = t.At
	b, err := json.Marshal(j)
	if err != nil {
		return err
	}
	if t.locked != nil && t.locked.id.TaskID == j.Reference.TaskID {
		_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".jobs SET data=$3,terminal=$4 WHERE pool=$1 AND task_id=$2", t.Key, j.Reference.TaskID, string(b), j.Terminal != nil)
		return err
	}
	_, err = t.ExecContext(ctx, "INSERT INTO "+t.Schema+`.jobs(pool,task_id,data,terminal) VALUES ($1,$2,$3,$4)
 ON CONFLICT(pool,task_id) DO UPDATE SET data=excluded.data,terminal=excluded.terminal`,
		t.Key, j.Reference.TaskID, string(b), j.Terminal != nil)
	return err
}

func (t *Tx) Attempt(ctx context.Context, id task.ExecutionID) (Attempt, error) {
	var a Attempt
	var data, token []byte
	if v := t.locked; v != nil && v.id == id && v.attempt != nil {
		data, token = v.attempt, v.token
		v.attempt, v.token = nil, nil
	} else if err := t.QueryRowContext(ctx, "SELECT data,token FROM "+t.Schema+".attempts WHERE pool=$1 AND id=$2", t.Key, id.AttemptID).Scan(&data, &token); err != nil {
		return a, err
	}
	if err := json.Unmarshal(data, &a); err != nil {
		return a, err
	}
	if a.Execution.ID != id {
		return Attempt{}, ErrScope
	}
	a.Execution.Token = token
	return a, nil
}

func (t *Tx) SaveAttempt(ctx context.Context, a Attempt) error {
	if a.End != nil {
		a.EndedAt = t.At
	}
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	id := a.Execution.ID
	if a.End == nil && a.LastRenewalID == "" {
		_, err = t.ExecContext(ctx, "INSERT INTO "+t.Schema+".attempts(pool,task_id,id,data,token,active) VALUES ($1,$2,$3,$4,$5,true)", t.Key, id.TaskID, id.AttemptID, string(data), a.Execution.Token)
		return err
	}
	// 续期、提交和收回只修改原活动尝试。批量维护无需读取或重写凭据。
	result, err := t.ExecContext(ctx, "UPDATE "+t.Schema+".attempts SET data=$4,active=$5 WHERE pool=$1 AND task_id=$2 AND id=$3 AND active", t.Key, id.TaskID, id.AttemptID, string(data), a.End == nil)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return ErrStale
	}
	return nil
}

func (t *Tx) Active(ctx context.Context) ([]Attempt, error) {
	if t.Parallel {
		return t.held, nil
	}
	query := "SELECT data,false FROM " + t.Schema + ".attempts WHERE pool=$1 AND active ORDER BY id"
	list, err := t.active(ctx, query, t.Key)
	if err != nil || !t.writing {
		return list, err
	}
	// 续期不会新增执行。只有打算把已到期占用视作空槽时才需等待可能在途的续期。
	// 若续期已修改快照中看到的行，PostgreSQL 会报 40001，整笔重新判定。
	if slices.ContainsFunc(list, func(a Attempt) bool { return !t.At.Before(a.Execution.ExpiresAt) }) {
		_, err = t.ExecContext(ctx, "SELECT id FROM "+t.Schema+".attempts WHERE pool=$1 AND active ORDER BY id FOR SHARE", t.Key)
	}
	return list, err
}

// ActiveFor 先按会话索引缩小范围，再比对完整身份。一次查询读取取消标记。
func (t *Tx) ActiveFor(ctx context.Context, s protocol.Session) ([]Attempt, error) {
	list, err := t.active(ctx, "SELECT a.data,COALESCE((j.data->>'Cancel')::boolean,false) FROM "+t.Schema+".attempts a JOIN "+t.Schema+".jobs j USING(pool,task_id) WHERE a.pool=$1 AND a.active AND (a.data #>> '{Execution,ID,Session,ID}')=$2 ORDER BY a.id", t.Key, s.ID)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list, func(a Attempt) bool { return a.Execution.ID.Session != s }), nil
}

func (t *Tx) active(ctx context.Context, query string, args ...any) ([]Attempt, error) {
	rows, err := t.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Attempt
	for rows.Next() {
		var data []byte
		var a Attempt
		if err = rows.Scan(&data, &a.CancelRequested); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &a); err != nil {
			return nil, err
		}
		list = append(list, a)
	}
	return list, rows.Err()
}

// Lookup 同一快照查原请求和会话失效标记。已有决定始终优先重放。
func (t *Tx) Lookup(ctx context.Context, r task.ClaimRequest) (claim Claim, found, invalid bool, err error) {
	raw := t.lookup
	invalid = t.invalid
	if !t.Parallel {
		err = t.QueryRowContext(ctx, "SELECT (SELECT data FROM "+t.Schema+".claims WHERE pool=$1 AND session_id=$2 AND request_id=$3), EXISTS(SELECT 1 FROM "+t.Schema+".invalidations WHERE pool=$1 AND session_id=$2)", t.Key, Key(r.Session), r.RequestID).Scan(&raw, &invalid)
	}
	if err != nil || raw == nil {
		return claim, false, invalid, err
	}
	if err = json.Unmarshal(raw, &claim); err != nil {
		return claim, false, invalid, err
	}
	if !r.LookupOnly && claim.Authority.CommandVersion != 0 && (Key(r.Authority) != Key(claim.Authority) || Key(r.Routes) != Key(claim.Routes)) {
		return claim, true, invalid, ErrConflict
	}
	return claim, true, invalid, nil
}

func (t *Tx) SaveClaim(ctx context.Context, c Claim) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	var pruneAfter any
	if c.Decision == task.NotApplied {
		base := t.At
		// LookupOnly 不带原期限。保留到当前同会话授权失效后，已撤销的旧
		// 许可无法重新安装。清理后迟到请求仍须通过最新授权和时限检查。
		if c.Authority.ValidUntil.IsZero() {
			for _, g := range t.Allocation.Grants {
				if g.Session == c.Authority.Session && g.Allowance.ExpiresAt.After(base) {
					base = g.Allowance.ExpiresAt
				}
			}
		}
		if c.Authority.ValidUntil.After(base) {
			base = c.Authority.ValidUntil
		}
		pruneAfter = base.Add(24 * time.Hour)
	}
	res, err := t.ExecContext(ctx, "INSERT INTO "+t.Schema+".claims(pool,session_id,request_id,data,prune_after) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", t.Key, Key(c.Authority.Session), c.RequestID, string(b), pruneAfter)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return ErrChanged
	}
	return err
}

func (t *Tx) StageStart(j Job, a Attempt) {
	j.UpdatedAt = t.At
	t.pending, t.started = &j, &a
}

// SaveStart 保证先有任务再插入尝试和请求决定。并行路径在 Load 前已写好任务。
// 最后一条语句返回数据库时钟。任一失败整笔回滚。
func (t *Tx) SaveStart(ctx context.Context, c Claim, deadline time.Time) error {
	j, a := t.pending, t.started
	attempt, err := json.Marshal(a)
	if err != nil {
		return err
	}
	decision, err := json.Marshal(c)
	if err != nil {
		return err
	}
	args := []any{t.Key, j.Reference.TaskID, a.Execution.ID.AttemptID, string(attempt), a.Execution.Token, Key(c.Authority.Session), c.RequestID, string(decision)}
	job := "SELECT $1::text AS pool,$2::text AS task_id"
	if !t.Parallel {
		data, err := json.Marshal(j)
		if err != nil {
			return err
		}
		args = append(args, string(data))
		job = "INSERT INTO " + t.Schema + `.jobs(pool,task_id,data,terminal) VALUES ($1,$2,$9,false)
 ON CONFLICT(pool,task_id) DO UPDATE SET data=excluded.data,terminal=false RETURNING pool,task_id`
	}
	var now time.Time
	if t.Mixed && c.Authority.Session.Worker.Source == protocol.Resident {
		// 仅成功新增的领取记一次进展。查证、空领和回滚不推进停滞窗口。
		_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".claim_lanes SET revision=revision+1 WHERE pool=$1 AND session_id=$2 AND allocation ? 'Protected'", t.Key, args[5])
		if err != nil {
			return err
		}
	}
	err = t.QueryRowContext(ctx, "WITH j AS ("+job+`), a AS (
 INSERT INTO `+t.Schema+`.attempts(pool,task_id,id,data,token,active)
 SELECT pool,task_id,$3,$4,$5,true FROM j RETURNING pool
 )
 INSERT INTO `+t.Schema+`.claims(pool,session_id,request_id,data)
 SELECT pool,$6,$7,$8 FROM a RETURNING clock_timestamp()`, args...).Scan(&now)
	if err == nil && !now.Before(deadline) {
		return ErrStale
	}
	return err
}
