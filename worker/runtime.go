package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker/internal/execution"
	"github.com/hwwadmin/yomi-spot/worker/internal/lifecycle"
)

type runtime struct {
	mu       sync.Mutex
	run      *runState
	offer    protocol.Offer
	tuning   Tuning
	executor *execution.Executor
}

// 每次 Run 独占一个完成信号，上一轮的超时不能取消下一轮。
type runState struct {
	shutdown chan struct{}
	done     chan struct{}
	cancel   context.CancelCauseFunc
	err      error
}

var errStoppedBeforeSession = errors.New("stopped before worker session")

func (w *runtime) requestStop(target *runState) *runState {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := w.run
	if r == nil || target != nil && target != r {
		return nil
	}
	select {
	case <-r.shutdown:
	default:
		if w.executor != nil {
			w.executor.Drain()
		} else {
			// 准备或注册阶段还没有执行，停止等待并走 Run 的清理路径。
			r.cancel(errStoppedBeforeSession)
		}
		close(r.shutdown)
	}
	return r
}

func (w *runtime) Shutdown(ctx context.Context) error {
	r := w.requestStop(nil)
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		r.cancel(ctx.Err())
		return ctx.Err()
	}
}

// New 创建可嵌入业务进程的 Worker。不同 Run 使用不同启动标识。
func New() Worker { return &runtime{} }

var errConfig = errors.New("invalid worker bindings")

func normalize(t Tuning) (Tuning, error) {
	if t.Slots < 0 || t.MaxPrefetch < 0 || t.ClaimTimeout < 0 || t.CommitTimeout < 0 || t.CollectInterval < 0 || t.ProgressInterval < 0 || t.MaxMetrics < 0 {
		return t, errConfig
	}
	if t.Slots == 0 {
		t.Slots = 1
	}
	if t.ClaimTimeout == 0 {
		t.ClaimTimeout = DefaultClaimTimeout
	}
	if t.CommitTimeout == 0 {
		t.CommitTimeout = 5 * time.Second
	}
	if t.CollectInterval == 0 {
		t.CollectInterval = 10 * time.Second
	}
	if t.MaxMetrics == 0 {
		t.MaxMetrics = 32
	}
	t.TypeLimits = slices.Clone(t.TypeLimits)
	return t, nil
}

func limits(t Tuning) execution.Limits {
	return execution.Limits{Slots: t.Slots, Types: t.TypeLimits, MaxPrefetch: t.MaxPrefetch, ClaimTimeout: t.ClaimTimeout, CommitTimeout: t.CommitTimeout, ProgressInterval: t.ProgressInterval}
}

func (w *runtime) Update(t Tuning) error {
	t, err := normalize(t)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.run == nil {
		return errors.New("worker is not running")
	}
	seen := map[protocol.TaskType]bool{}
	for _, l := range t.TypeLimits {
		if l.MaxSlots < 0 || seen[l.Type] || !slices.Contains(w.offer.Types, l.Type) {
			return errConfig
		}
		seen[l.Type] = true
	}
	w.tuning = t
	w.offer.Slots, w.offer.TypeLimits, w.offer.MaxPrefetch = t.Slots, t.TypeLimits, t.MaxPrefetch
	if w.executor != nil {
		w.executor.Update(limits(t))
	}
	return nil
}

func (w *runtime) current() (protocol.Offer, Tuning) {
	w.mu.Lock()
	defer w.mu.Unlock()
	o := w.offer
	o.Types = slices.Clone(o.Types)
	o.TypeLimits = slices.Clone(o.TypeLimits)
	return o, w.tuning
}

func timing(t Timing) (Timing, error) {
	if t.DrainBeforeExpiry < 0 {
		return Timing{}, errConfig
	}
	if t.RegistrationTimeout < 0 || t.PrepareTimeout < 0 || t.CheckTimeout < 0 || t.CleanupTimeout < 0 || t.ControlTimeout < 0 || t.HeartbeatInterval < 0 || t.InterruptionInterval < 0 || t.RenewBefore < 0 || t.DrainTimeout < 0 || t.CollectTimeout < 0 {
		return t, errConfig
	}
	if t.RegistrationTimeout == 0 {
		t.RegistrationTimeout = 10 * time.Minute
	}
	if t.PrepareTimeout == 0 {
		t.PrepareTimeout = 30 * time.Second
	}
	if t.CheckTimeout == 0 {
		t.CheckTimeout = 5 * time.Second
	}
	if t.CleanupTimeout == 0 {
		t.CleanupTimeout = 5 * time.Second
	}
	if t.ControlTimeout == 0 {
		t.ControlTimeout = 5 * time.Second
	}
	if t.HeartbeatInterval == 0 {
		t.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if t.InterruptionInterval == 0 {
		t.InterruptionInterval = time.Second
	}
	if t.RenewBefore == 0 {
		t.RenewBefore = DefaultRenewBefore
	}
	if t.DrainTimeout == 0 {
		t.DrainTimeout = 5 * time.Second
	}
	if t.CollectTimeout == 0 {
		t.CollectTimeout = time.Second
	}
	return t, nil
}

func (w *runtime) Run(ctx context.Context, b Bindings) (result error) {
	return w.runWorker(ctx, b, nil, 0)
}

// RunManaged 将宿主取消转换为一次优雅停机。宽限到期后强制取消，
// 始终等运行和清理结束才返回。适用于只提供单个运行上下文的宿主。
func RunManaged(host context.Context, b Bindings, grace time.Duration) error {
	if grace <= 0 {
		return errConfig
	}
	if err := host.Err(); err != nil {
		return err
	}
	return new(runtime).runWorker(context.WithoutCancel(host), b, host, grace)
}

var errGraceExpired = errors.New("worker shutdown grace expired")

func (w *runtime) runWorker(ctx context.Context, b Bindings, host context.Context, grace time.Duration) (result error) {
	c := b.Config
	t, err := timing(c.Timing)
	if err != nil || (c.CreateWorkRoot || c.MinFreeBytes > 0) && c.WorkRoot == "" || b.Tasks == nil || b.Control == nil || c.Pool.Name == "" || c.Pool.Namespace == "" || c.Source != protocol.Resident && c.Source != protocol.Spot ||
		c.Source == protocol.Resident && c.ResidentID == "" || c.Source == protocol.Spot && (b.Guest == nil || c.ResidentID != "") {
		return errConfig
	}
	if !b.ValidUntil.IsZero() {
		if !time.Now().Before(b.ValidUntil.Add(-t.DrainBeforeExpiry)) {
			return errConfig
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, b.ValidUntil)
		defer cancel()
	}
	if bound, ok := b.Tasks.(BoundSource); ok {
		if len(b.Handlers) != 0 {
			return errConfig
		}
		b.Handlers = bound.Handlers()
	}
	handlers := make(map[protocol.TaskType]Binding)
	var types []protocol.TaskType
	for _, h := range b.Handlers {
		if h.Type.Name == "" || h.Type.InputVersion == "" || h.Type.OutputVersion == "" || h.Handle == nil || h.Timeout < 0 || handlers[h.Type].Handle != nil || h.NeedsWorkDir && c.WorkRoot == "" {
			return errConfig
		}
		handlers[h.Type] = h
		types = append(types, h.Type)
	}
	if len(types) == 0 {
		return errConfig
	}
	w.mu.Lock()
	if w.run != nil {
		w.mu.Unlock()
		return errors.New("worker already running")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	r := &runState{shutdown: make(chan struct{}), done: make(chan struct{}), cancel: cancel}
	w.run = r
	w.offer = protocol.Offer{Types: types}
	w.mu.Unlock()
	if host != nil {
		stop := context.AfterFunc(host, func() {
			if w.requestStop(r) == nil {
				return
			}
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-timer.C:
				r.cancel(errGraceExpired)
			case <-r.done:
			}
		})
		defer stop()
	}
	defer func() {
		w.mu.Lock()
		cancel(nil)
		if context.Cause(ctx) == errGraceExpired {
			result = errors.Join(context.DeadlineExceeded, result)
		}
		r.err = result
		w.run = nil
		w.executor = nil
		w.offer = protocol.Offer{}
		w.tuning = Tuning{}
		close(r.done)
		w.mu.Unlock()
	}()
	if err = w.Update(c.Tuning); err != nil {
		return err
	}
	if t.DrainBeforeExpiry > 0 && !b.ValidUntil.IsZero() {
		timer := time.AfterFunc(time.Until(b.ValidUntil.Add(-t.DrainBeforeExpiry)), func() { w.requestStop(r) })
		defer timer.Stop()
	}
	// 抢占中的机器不能重新启动处理器。就绪前再查一次，覆盖较慢的准备和注册过程。
	checkSpot := func(ctx context.Context) (*protocol.Interruption, error) {
		observer, ok := b.Guest.(InterruptionObserver)
		if c.Source != protocol.Spot || !ok {
			return nil, nil
		}
		call, cancel := context.WithTimeout(ctx, t.ControlTimeout)
		defer cancel()
		notice, err := observer.Interruption(call)
		if err != nil || call.Err() != nil {
			return nil, errors.New("interruption check failed")
		}
		if notice != nil {
			return notice, ErrInterrupted
		}
		return nil, nil
	}
	if _, err = checkSpot(ctx); err != nil {
		if context.Cause(ctx) == errStoppedBeforeSession {
			return nil
		}
		return err
	}
	if b.Module.Cleanup != nil {
		defer func() {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), t.CleanupTimeout)
			defer stop()
			if err := b.Module.Cleanup(cleanup); err != nil && result == nil {
				result = errors.New("worker cleanup failed")
			}
		}()
	}
	if b.Module.Prepare != nil {
		call, cancel := context.WithTimeout(ctx, t.PrepareTimeout)
		err = b.Module.Prepare(call)
		if err == nil {
			err = call.Err()
		}
		cancel()
		if context.Cause(ctx) == errStoppedBeforeSession {
			return nil
		}
		if err != nil {
			return errors.New("worker preparation failed")
		}
	}
	if c.CreateWorkRoot {
		if err := createRoot(c.WorkRoot); err != nil {
			emit(b.Events, "workdir_create_failed", task.Execution{}, "")
			return err
		}
	}
	offer, _ := w.current()
	reg := protocol.Registration{Pool: c.Pool, Source: c.Source, ResidentID: c.ResidentID, BootID: protocol.NewID(), Build: c.Build,
		Offer: offer, Features: slices.Clone(c.Features), HeartbeatInterval: t.HeartbeatInterval, Versions: protocol.Versions{Min: 1, Max: 1}}
	if src, ok := b.Tasks.(task.CapableSource); ok {
		reg.Claims = src.Capabilities()
		if reg.Claims.Scope == "" {
			return errConfig
		}
		if reg.Claims.Buffered {
			if _, ok := b.Tasks.(task.PrefetchController); !ok {
				return errConfig
			}
		}
	}
	if c.Source == protocol.Spot {
		call, cancel := context.WithTimeout(ctx, t.ControlTimeout)
		id, err := b.Guest.Identity(call)
		cancel()
		if context.Cause(ctx) == errStoppedBeforeSession {
			return nil
		}
		if err != nil || id.ID == "" {
			return errors.New("instance identity unavailable")
		}
		reg.Instance = &id
	}
	for {
		select {
		case <-r.shutdown:
			return nil
		default:
		}
		reg.Offer, _ = w.current()
		registered, err := register(ctx, b.Control, t, reg, checkSpot)
		if context.Cause(ctx) == errStoppedBeforeSession {
			return nil
		}
		if err != nil {
			return err
		}
		err = w.session(ctx, b, t, reg, registered, handlers, checkSpot)
		w.mu.Lock()
		w.executor = nil
		w.mu.Unlock()
		if context.Cause(ctx) == errStoppedBeforeSession {
			return nil
		}
		if !errors.Is(err, protocol.ErrRegisterRequired) {
			return err
		}
		previous := registered.Session
		reg.Previous = &previous
		reg.BootID = protocol.NewID()
	}
}

// 只有短暂不可用和单次请求超时可以重试。注册回执丢失后复用原请求。
func register(ctx context.Context, control Control, t Timing, reg protocol.Registration, checkSpot func(context.Context) (*protocol.Interruption, error)) (protocol.Registered, error) {
	ctx, cancel := context.WithTimeout(ctx, t.RegistrationTimeout)
	defer cancel()
	for delay := 100 * time.Millisecond; ; delay = min(delay*2, 5*time.Second) {
		if ctx.Err() != nil {
			return protocol.Registered{}, ctx.Err()
		}
		call, stop := context.WithTimeout(ctx, t.ControlTimeout)
		reply, err := control.Register(call, reg)
		stop()
		if ctx.Err() != nil {
			return protocol.Registered{}, ctx.Err()
		}
		if err == nil {
			return reply, nil
		}
		if !errors.Is(err, protocol.ErrUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			return protocol.Registered{}, errors.New("worker registration failed")
		}
		select {
		case <-ctx.Done():
			return protocol.Registered{}, ctx.Err()
		case <-time.After(min(delay, t.InterruptionInterval)):
		}
		if _, err = checkSpot(ctx); err != nil {
			return protocol.Registered{}, err
		}
	}
}

func (w *runtime) session(ctx context.Context, b Bindings, t Timing, reg protocol.Registration, registered protocol.Registered, handlers map[protocol.TaskType]Binding, checkSpot func(context.Context) (*protocol.Interruption, error)) error {
	c, offer := b.Config, reg.Offer
	var err error
	id := registered.Session
	if id.Scope == "" || id.ID == "" || id.Generation == 0 || id.BootID != reg.BootID || id.Worker.Pool != c.Pool || id.Worker.Source != c.Source ||
		id.Worker.ID == "" || c.Source == protocol.Resident && id.Worker.ID != c.ResidentID || reg.Claims.Scope != "" && id.Scope != reg.Claims.Scope ||
		registered.Version != 1 || registered.Mode != protocol.SingleSource && !slices.Contains(reg.Claims.Modes, registered.Mode) {
		return errConfig
	}
	base := context.WithoutCancel(ctx)
	work, stop := context.WithCancel(base)
	if !b.ValidUntil.IsZero() {
		var expire context.CancelFunc
		work, expire = context.WithDeadline(work, b.ValidUntil)
		defer expire()
	}
	defer stop()
	run := func(ctx context.Context, x task.Execution, data []byte, report func(context.Context, task.Progress) error) task.Completion {
		return handlers[x.Route.Type].invoke(ctx, c.WorkRoot, x, data, report, b.Events)
	}
	w.mu.Lock()
	e := execution.New(work, b.Tasks, run, limits(w.tuning), t.RenewBefore)
	e.SpreadFirstClaim = reg.Previous != nil && id.Worker.Source == protocol.Spot
	if b.Events != nil {
		e.Observe = func(code string, x task.Execution, out task.Outcome) { emit(b.Events, code, x, out) }
	}
	w.executor = e
	select {
	case <-w.run.shutdown:
		e.Drain()
	default:
	}
	w.mu.Unlock()
	state := lifecycle.State{ID: id, Mode: registered.Mode, Executor: e}
	needsDir := slices.ContainsFunc(b.Handlers, func(h Binding) bool { return h.NeedsWorkDir })
	if needsDir || c.MinFreeBytes > 0 || b.Module.Check != nil {
		state.Check = func(ctx context.Context) bool {
			call, cancel := context.WithTimeout(ctx, t.CheckTimeout)
			defer cancel()
			state.ReasonCode = ""
			if c.MinFreeBytes > 0 && !hasSpace(c.WorkRoot, c.MinFreeBytes) {
				state.ReasonCode = "workdir_space"
				return false
			}
			if needsDir {
				if reason := probeRoot(c.WorkRoot); reason != "" {
					state.ReasonCode = reason
					emit(b.Events, reason, task.Execution{ID: task.ExecutionID{Session: id}}, "")
					return false
				}
			}
			if b.Module.Check == nil {
				return call.Err() == nil
			}
			h, err := b.Module.Check(call)
			if err != nil || call.Err() != nil {
				state.ReasonCode = "check_failed"
			} else if !h.Ready {
				state.ReasonCode = h.ReasonCode
			}
			return err == nil && h.Ready && call.Err() == nil
		}
	}
	if startupNotice, err := checkSpot(ctx); err != nil {
		ack := protocol.Acknowledgement{Version: registered.Command.Version, ClaimsStopped: true, Drained: true}
		seq := uint64(1)
		if startupNotice != nil {
			// 注册期间出现抢占也要让控制端封住这台机器，不能只注销当前会话。
			call, finish := context.WithTimeout(base, t.ControlTimeout)
			_, _ = b.Control.Heartbeat(call, protocol.Heartbeat{Session: id, Sequence: seq, Phase: protocol.Stopping, Offer: offer, Applied: ack, Interruption: startupNotice})
			finish()
			seq++
		}
		call, finish := context.WithTimeout(base, t.ControlTimeout)
		_ = b.Control.Leave(call, protocol.Departure{Session: id, Sequence: seq, Applied: ack})
		finish()
		return err
	}
	if err = state.Apply(ctx, registered.Command); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() { defer close(done); e.Run(id) }()
	seq, err := w.control(ctx, b, &state, t)
	e.StopClaims(base)
	if ctx.Err() != nil || err != nil {
		e.Cancel(base)
	}
	drain, finish := context.WithTimeout(base, t.DrainTimeout)
	idleErr := e.WaitIdle(drain)
	finish()
	if idleErr != nil {
		e.Cancel(base)
	}
	stop()
	<-done
	snap := e.Snapshot()
	if !errors.Is(err, protocol.ErrRegisterRequired) && (b.ValidUntil.IsZero() || time.Now().Before(b.ValidUntil)) {
		call, cancel := context.WithTimeout(base, t.ControlTimeout)
		drained := idleErr == nil && snap.ClaimsStopped && snap.Occupied.Empty() && externalIdle(call, b.Tasks, id)
		_ = b.Control.Leave(call, protocol.Departure{Session: id, Sequence: seq + 1, Occupied: snap.Occupied,
			Applied: protocol.Acknowledgement{Version: state.Command.Version, ClaimsStopped: snap.ClaimsStopped, Drained: drained}})
		cancel()
	}
	if err != nil {
		return err
	}
	return idleErr
}

func externalIdle(ctx context.Context, source task.TaskSource, id protocol.Session) bool {
	reader, ok := source.(task.OccupancyReader)
	if !ok {
		return true
	}
	if reader.Scope() != id.Scope {
		return false
	}
	active, err := reader.Active(ctx, id)
	return err == nil && len(active) == 0
}

func (w *runtime) collect(ctx context.Context, m Module, t Timing, out chan<- []protocol.Metric) {
	for ctx.Err() == nil {
		_, limits := w.current()
		call, cancel := context.WithTimeout(ctx, t.CollectTimeout)
		rows, err := m.Collect(call)
		if err == nil && call.Err() == nil {
			var values []protocol.Metric
			for _, v := range rows {
				if len(values) >= limits.MaxMetrics {
					break
				}
				if v.Valid() {
					values = append(values, v)
				}
			}
			select {
			case out <- values:
			default:
			}
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-time.After(limits.CollectInterval):
		}
	}
}

func (w *runtime) control(ctx context.Context, b Bindings, s *lifecycle.State, t Timing) (uint64, error) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		s.Executor.StopClaims(context.WithoutCancel(ctx))
		cancel()
		wg.Wait()
	}()
	metrics := make(chan []protocol.Metric, 1)
	if b.Module.Collect != nil {
		wg.Go(func() { w.collect(ctx, b.Module, t, metrics) })
	}
	hb := time.NewTicker(t.HeartbeatInterval)
	defer hb.Stop()
	// 和心跳分开轮询。即使控制调用尚未返回，也要先在本机停领、取消和归还。
	notices := make(chan *protocol.Interruption, 1)
	if observer, ok := b.Guest.(InterruptionObserver); ok && b.Config.Source == protocol.Spot {
		wg.Go(func() {
			poll := time.NewTicker(t.InterruptionInterval)
			defer poll.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-poll.C:
				}
				call, stop := context.WithTimeout(ctx, t.ControlTimeout)
				notice, err := observer.Interruption(call)
				stop()
				if err == nil && notice != nil {
					s.Executor.Cancel(ctx)
					notices <- notice
					return
				}
			}
		})
	}
	var seq uint64
	var idle time.Time
	var interruption *protocol.Interruption
	shutdown := w.run.shutdown
	var drained <-chan struct{}
	for {
		if ctx.Err() != nil {
			return seq, ctx.Err()
		}
		if s.Command.Intent == protocol.Stop {
			return seq, nil
		}
		seq++
		offer, _ := w.current()
		idleOutside := true
		if s.Command.Intent == protocol.Drain {
			call, stop := context.WithTimeout(ctx, t.ControlTimeout)
			idleOutside = externalIdle(call, b.Tasks, s.ID)
			stop()
		}
		if shutdown == nil && s.Command.Intent == protocol.Run {
			s.Healthy, s.ReasonCode = false, "local_shutdown"
		}
		msg := s.Heartbeat(ctx, seq, offer, idleOutside)
		if msg.Applied.Drained {
			if idle.IsZero() {
				idle = time.Now()
			}
			msg.IdleSince = idle
		} else {
			idle = time.Time{}
		}
		msg.Interruption = interruption
		select {
		case msg.Metrics = <-metrics:
		default:
		}
		call, stop := context.WithTimeout(ctx, t.ControlTimeout)
		command, err := b.Control.Heartbeat(call, msg)
		stop()
		if interruption != nil {
			return seq, ErrInterrupted
		}
		select {
		case interruption = <-notices:
			continue
		default:
		}
		if errors.Is(err, protocol.ErrRegisterRequired) {
			// 在旧尝试继续续租和提交期间，不能启动新的执行器或重复 Prepare。
			s.Executor.StopClaims(ctx)
			snap := s.Executor.Snapshot()
			if snap.ClaimsStopped && snap.Occupied.Empty() {
				return seq, protocol.ErrRegisterRequired
			}
		}
		if err == nil && command.Session == s.ID && command.Version >= s.Command.Version {
			if w.executor.TakeResourceBlock() && command.Intent == protocol.Run {
				// 先上报不可用，至少等到下一次心跳才允许恢复。
				s.Healthy = false
			} else if err = s.Apply(ctx, command); err != nil {
				return seq, err
			}
		}
		select {
		case <-ctx.Done():
			return seq, ctx.Err()
		case <-shutdown:
			shutdown = nil
			idle := make(chan struct{})
			drained = idle
			wg.Go(func() {
				if s.Executor.WaitIdle(ctx) == nil {
					close(idle)
				}
			})
		case <-drained:
			select {
			case interruption = <-notices:
				continue
			default:
				return seq, nil
			}
		case <-hb.C:
		case interruption = <-notices:
		}
	}
}
