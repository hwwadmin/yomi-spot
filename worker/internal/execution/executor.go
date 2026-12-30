package execution

import (
	"context"
	"errors"
	"hash/fnv"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type Limits struct {
	Slots, MaxPrefetch          int
	Types                       []protocol.TypeLimit
	ClaimTimeout, CommitTimeout time.Duration
	ProgressInterval            time.Duration
}

type Handler func(context.Context, task.Execution, []byte, func(context.Context, task.Progress) error) task.Completion

// Executor 串行发起领取。已取得的执行各自管理续期和收尾，不阻塞下一次领取。
type Executor struct {
	Observe                                  func(string, task.Execution, task.Outcome) // 只在启动前设置。
	SpreadFirstClaim                         bool                                       // 只在启动前配置，竞价会话重新注册后错开首次领取。
	blocked                                  bool
	draining                                 bool
	idleDelay                                time.Duration
	mu                                       sync.Mutex
	ctx                                      context.Context
	source                                   task.TaskSource
	handle                                   Handler
	limits                                   Limits
	renewBefore                              time.Duration
	command                                  protocol.Command
	enabled, closing, interrupted, watchDown bool
	poll                                     context.CancelFunc
	wake                                     chan struct{}
	next                                     time.Time
	jobs                                     map[string]*job
	wg                                       sync.WaitGroup
}

type job struct {
	key     task.ClaimKey
	stage   string
	x       task.Execution
	renewal string
	cancel  context.CancelFunc
	revoked task.Ownership
}

func New(ctx context.Context, source task.TaskSource, h Handler, l Limits, renewBefore time.Duration) *Executor {
	return &Executor{ctx: ctx, source: source, handle: h, limits: l, renewBefore: renewBefore, wake: make(chan struct{}, 1), jobs: make(map[string]*job)}
}

func (e *Executor) emit(code string, x task.Execution, out task.Outcome) {
	if e.Observe != nil {
		e.Observe(code, x, out)
	}
}

func (e *Executor) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Executor) Update(l Limits) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.limits = l
	e.signal()
}

// TakeResourceBlock 取走停领信号。并发出现的新信号仍阻止本轮 Apply。
func (e *Executor) TakeResourceBlock() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	was := e.blocked
	e.blocked = false
	return was
}

func (e *Executor) Apply(ctx context.Context, c protocol.Command) error {
	if c.Intent != protocol.Run || c.Permit == nil {
		return e.StopClaims(ctx)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	// 抢占是本次运行的终态。迟到的心跳回包不能重启领取，也不能打断抢占上报。
	if e.interrupted || e.blocked || e.draining {
		return nil
	}
	if !time.Now().Before(c.Permit.ExpiresAt) {
		return errors.New("permit unavailable")
	}
	if e.command.Version != 0 && (c.Session != e.command.Session || c.Version < e.command.Version) {
		return errors.New("stale command")
	}
	if !e.enabled || c.Version != e.command.Version && !sameCapacity(e.command.Permit, c.Permit) {
		e.next = time.Time{}
		e.idleDelay = 0
	}
	e.command = c.Clone()
	e.enabled = true
	e.signal()
	return nil
}

// 延长相同领取额度时保留空闲退避，恢复领取或真正改变容量时立即重查。
func sameCapacity(a, b *protocol.Permit) bool {
	return a != nil && b != nil && a.Mode == b.Mode && a.Quota == b.Quota && a.MaxPrefetch == b.MaxPrefetch &&
		a.ReservationWindow == b.ReservationWindow && slices.Equal(a.RouteQuotas, b.RouteQuotas) && reflect.DeepEqual(a.Capacity, b.Capacity)
}

// Drain 封住本次运行的领取入口，包括已经发出的心跳所带回的新许可。
func (e *Executor) Drain() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.draining = true
	e.stopClaimsLocked()
}

func (e *Executor) StopClaims(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stopClaimsLocked()
	return nil
}

func (e *Executor) stopClaimsLocked() {
	if e.enabled {
		_, e.closing = e.source.(task.PrefetchController)
		e.enabled = false
		if e.poll != nil {
			e.poll()
		}
		e.signal()
	}
}

func (e *Executor) Cancel(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stopClaimsLocked()
	e.interrupted = true
	for _, j := range e.jobs {
		if j.cancel != nil {
			j.cancel()
		}
	}
	return nil
}

func (e *Executor) Snapshot() Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := Snapshot{ResourceBlocked: e.blocked, ClaimsStopped: !e.enabled && !e.closing && e.poll == nil, PendingRenewals: make(map[task.ExecutionID]string)}
	if e.poll != nil {
		s.Occupied.Claiming++
	}
	for _, j := range e.jobs {
		if j.stage == "lookup" {
			s.PendingClaims = append(s.PendingClaims, j.key)
			s.Occupied.Unresolved++
			continue
		}
		id := j.x.ID
		s.Active = append(s.Active, id)
		if j.renewal != "" {
			s.PendingRenewals[id] = j.renewal
		}
		switch j.stage {
		case "running":
			s.Occupied.Executing++
		case "commit":
			s.Occupied.Committing++
		case "release":
			s.Occupied.Releasing++
		case "verify":
			s.Occupied.Unresolved++
			s.PendingCommits = append(s.PendingCommits, id)
		case "return":
			s.Occupied.Unresolved++
			s.PendingReleases = append(s.PendingReleases, id)
		}
		i := slices.IndexFunc(s.Usage, func(u protocol.RouteUsage) bool { return u.Route == j.x.Route })
		if i < 0 {
			s.Usage = append(s.Usage, protocol.RouteUsage{Route: j.x.Route, Slots: 1})
		} else {
			s.Usage[i].Slots++
		}
	}
	return s
}

func (e *Executor) WaitIdle(ctx context.Context) error {
	for {
		s := e.Snapshot()
		if s.ClaimsStopped && s.Occupied.Empty() {
			return nil
		}
		if !wait(ctx, 5*time.Millisecond) {
			return ctx.Err()
		}
	}
}

func wait(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// Run 退出前等待所有调用归还，宿主可在外层 Run 返回后释放依赖。
func (e *Executor) Run(id protocol.Session) {
	defer e.wg.Wait()
	if v, ok := e.source.(task.Revocations); ok {
		e.mu.Lock()
		e.watchDown = true
		e.mu.Unlock()
		e.wg.Go(func() { e.watch(v, id) })
	}
	for e.ctx.Err() == nil {
		if e.pull() {
			continue
		}
		e.mu.Lock()
		delay := max(20*time.Millisecond, time.Until(e.next))
		if e.closing {
			delay = 20 * time.Millisecond
		}
		if e.enabled {
			delay = min(delay, max(0, time.Until(e.command.Permit.ExpiresAt)))
		}
		e.mu.Unlock()
		select {
		case <-e.ctx.Done():
			return
		case <-e.wake:
		case <-time.After(delay):
		}
	}
}

func (e *Executor) available(c protocol.Command) ([]protocol.Route, int) {
	p := c.Permit
	room := min(e.limits.Slots, p.Quota, p.Capacity.Slots) - len(e.jobs)
	if room <= 0 {
		return nil, 0
	}
	used := make(map[protocol.TaskType]int)
	byRoute := make(map[protocol.Route]int)
	for _, j := range e.jobs {
		if j.stage == "lookup" {
			return nil, 0
		}
		used[j.x.Route.Type]++
		byRoute[j.x.Route]++
	}
	var routes []protocol.Route
	batch := room
	for _, r := range p.Capacity.Routes {
		n := room
		for _, ls := range [][]protocol.TypeLimit{p.Capacity.TypeLimits, e.limits.Types} {
			for _, l := range ls {
				if l.Type == r.Type {
					n = min(n, l.MaxSlots-used[r.Type])
				}
			}
		}
		if len(p.RouteQuotas) > 0 {
			quota := 0
			for _, u := range p.RouteQuotas {
				if u.Route == r {
					quota = u.Slots
				}
			}
			n = min(n, quota-byRoute[r])
		}
		if n > 0 {
			routes = append(routes, r)
			batch = min(batch, n)
		}
	}
	return routes, batch
}

// 按新会话 ID 把第一批竞价请求散开。绝不占用领取许可、连接或在途槽位。
// 等待发生在发起请求前，醒来重读指令、额度及有效期，不为短许可延长截止时间。
func recoveryDelay(session string, timeout, valid time.Duration) time.Duration {
	window := min(2*time.Second, timeout/2, valid/4)
	if window <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(session))
	return time.Duration(uint64(window) * uint64(h.Sum32()) >> 32)
}

func (e *Executor) pull() bool {
	e.mu.Lock()
	c := e.command
	now := time.Now()
	buffer, buffered := e.source.(task.PrefetchController)
	if e.enabled && !now.Before(c.Permit.ExpiresAt) {
		e.enabled = false
		e.closing = buffered
	}
	closing := e.closing
	if !closing && (!e.enabled || e.watchDown || now.Before(e.next)) {
		e.mu.Unlock()
		return false
	}
	routes, room := e.available(c)
	if !closing && len(routes) == 0 {
		e.mu.Unlock()
		return false
	}
	p := c.Permit
	if !closing && e.SpreadFirstClaim {
		e.SpreadFirstClaim = false
		if delay := recoveryDelay(c.Session.ID, e.limits.ClaimTimeout, p.ExpiresAt.Sub(now)); delay > 0 {
			e.next = now.Add(delay)
			e.mu.Unlock()
			return false
		}
	}
	auth := task.Authority{Session: c.Session, CommandVersion: c.Version, GrantVersion: p.GrantVersion, Mode: p.Mode, ValidUntil: p.ExpiresAt}
	deadline := now.Add(e.limits.ClaimTimeout)
	if !closing && deadline.After(p.ExpiresAt) {
		deadline = p.ExpiresAt
	}
	ctx, cancel := context.WithDeadline(e.ctx, deadline)
	e.poll = cancel
	count := min(room, e.limits.MaxPrefetch, p.MaxPrefetch)
	e.mu.Unlock()
	var results []task.ClaimResult
	var err error
	var retry time.Time
	if closing || buffered && count > 0 {
		req := task.PrefetchLimit{Authority: auth, Routes: routes, Limit: count}
		if closing {
			req.Limit = 0
		} else if p.GrantVersion.Epoch != 0 {
			req.Decide = task.BindPrefetch(req, p.ReservationWindow)
		}
		results, err = buffer.SetPrefetch(ctx, req)
	} else {
		req := task.ClaimRequest{Authority: auth, RequestID: protocol.NewID(), Routes: routes}
		if p.GrantVersion.Epoch != 0 {
			req.Decide = task.BindClaim(req, p.ReservationWindow)
		}
		r, claimErr := e.source.Claim(ctx, req)
		if claimErr != nil && ctx.Err() == nil {
			e.emit("claim_error", task.Execution{ID: task.ExecutionID{Session: c.Session}}, "")
		}
		if r.RequestID != req.RequestID {
			r = task.ClaimResult{RequestID: req.RequestID, Decision: task.Unknown}
		}
		if r.Decision == task.NotApplied && r.Execution == nil {
			retry = r.RetryAt
		}
		results = []task.ClaimResult{r}
	}
	cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.poll = nil
	if closing && err == nil {
		e.closing = false
	}
	accepted := false
	for _, r := range results {
		if (r.Decision == task.NotApplied || r.Decision == task.Lost) && r.Execution == nil {
			continue
		}
		if r.RequestID == "" || e.jobs[r.RequestID] != nil {
			continue
		}
		j := &job{stage: "lookup", key: task.ClaimKey{Session: c.Session, RequestID: r.RequestID}}
		e.jobs[r.RequestID] = j
		release := closing || r.Execution != nil && !slices.Contains(routes, r.Execution.Route)
		e.wg.Go(func() { e.process(j, r, c, release) })
		accepted = true
	}
	if !accepted {
		if len(results) == 1 && results[0].Decision == task.NotApplied && results[0].Reason == task.GrantInvalid {
			// 当前许可已明确失效，等待心跳刷新。迟到的拒绝不能停止新指令。
			if e.command.Version == c.Version {
				e.stopClaimsLocked()
			}
			return false
		}
		ceiling := 800 * time.Millisecond
		if len(results) == 1 && results[0].Decision == task.NotApplied && results[0].Reason == task.NoMatchingWork {
			ceiling = 3 * time.Second
		}
		e.idleDelay = min(ceiling, max(40*time.Millisecond, 2*e.idleDelay))
		if p.ReservationWindow > 0 {
			e.idleDelay = min(e.idleDelay, max(10*time.Millisecond, p.ReservationWindow/3))
		}
		e.next = time.Now().Add(e.idleDelay)
		if retry.After(e.next) {
			e.next = retry
		}
	} else {
		e.idleDelay = 0
	}
	return accepted
}
