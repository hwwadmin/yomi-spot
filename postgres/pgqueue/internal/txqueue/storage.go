package txqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
	var b []byte
	err := t.QueryRowContext(ctx, "SELECT data FROM "+t.Schema+".jobs WHERE pool=$1 AND task_id=$2", t.Key, id).Scan(&b)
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
	_, err = t.ExecContext(ctx, "INSERT INTO "+t.Schema+`.jobs(pool,task_id,data,terminal) VALUES ($1,$2,$3,$4)
 ON CONFLICT(pool,task_id) DO UPDATE SET data=excluded.data,terminal=excluded.terminal`,
		t.Key, j.Reference.TaskID, string(b), j.Terminal != nil)
	return err
}

func (t *Tx) Attempt(ctx context.Context, id task.ExecutionID) (Attempt, error) {
	var a Attempt
	var data, token []byte
	if err := t.QueryRowContext(ctx, "SELECT data,token FROM "+t.Schema+".attempts WHERE pool=$1 AND id=$2", t.Key, id.AttemptID).Scan(&data, &token); err != nil {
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
	return t.active(ctx, "SELECT data,false FROM "+t.Schema+".attempts WHERE pool=$1 AND active ORDER BY id", t.Key)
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

func (t *Tx) Lookup(ctx context.Context, r task.ClaimRequest) (Claim, bool, error) {
	var c Claim
	var b []byte
	err := t.QueryRowContext(ctx, "SELECT data FROM "+t.Schema+".claims WHERE pool=$1 AND session_id=$2 AND request_id=$3", t.Key, Key(r.Session), r.RequestID).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return c, false, nil
	}
	if err != nil {
		return c, false, err
	}
	if err = json.Unmarshal(b, &c); err != nil {
		return c, false, err
	}
	if !r.LookupOnly && c.Authority.CommandVersion != 0 && (Key(r.Authority) != Key(c.Authority) || Key(r.Routes) != Key(c.Routes)) {
		return c, true, ErrConflict
	}
	return c, true, nil
}

func (t *Tx) SaveClaim(ctx context.Context, c Claim) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	var pruneAfter any
	if c.Decision == task.NotApplied && !c.Authority.ValidUntil.IsZero() {
		base := t.At
		if c.Authority.ValidUntil.After(base) {
			base = c.Authority.ValidUntil
		}
		pruneAfter = base.Add(24 * time.Hour)
	}
	_, err = t.ExecContext(ctx, "INSERT INTO "+t.Schema+".claims(pool,session_id,request_id,data,prune_after) VALUES($1,$2,$3,$4,$5)", t.Key, Key(c.Authority.Session), c.RequestID, string(b), pruneAfter)
	return err
}
