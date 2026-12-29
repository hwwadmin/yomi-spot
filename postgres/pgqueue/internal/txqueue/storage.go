package txqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Job 是两类入口共用的持久运行事实。业务表不复制输入和输出。
type Job struct {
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
	rows, err := t.QueryContext(ctx, "SELECT data FROM "+t.Schema+".attempts WHERE pool=$1 AND active ORDER BY id", t.Key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []Attempt
	for rows.Next() {
		var data []byte
		if err = rows.Scan(&data); err != nil {
			return nil, err
		}
		var a Attempt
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
	_, err = t.ExecContext(ctx, "INSERT INTO "+t.Schema+".claims(pool,session_id,request_id,data) VALUES($1,$2,$3,$4)", t.Key, Key(c.Authority.Session), c.RequestID, string(b))
	return err
}
