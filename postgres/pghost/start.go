// Package pghost 装配嵌入式 PostgreSQL 调度端。连接、迁移、认证和监听归宿主所有。
package pghost

import (
	"context"
	"errors"
	"slices"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/task"
)

// Config 两种任务源共用。State.DB 留空时复用 Queue.DB。
type Config struct {
	Engine    engine.Config
	State     pgstate.Config
	Queue     pgqueue.Binding
	Pool      engine.PoolConfig
	Providers []engine.ProviderBinding
	Events    chan<- engine.Event
}

// Prepared 持有与实际任务库绑定的装配。复制后修改 Pool 策略再 Apply。
// Queue 或映射改变时重新 Prepare。启动后 Engine、State 和 Events 不随 Apply 更换。
type Prepared struct {
	Pool      engine.PoolConfig
	Providers []engine.ProviderBinding
	config    engine.Config
	state     pgstate.Config
	events    chan<- engine.Event
	queue     task.Scheduler
}

func prepared(c Config, s task.Scheduler) Prepared {
	if c.State.DB == nil {
		c.State.DB = c.Queue.DB
	}
	return Prepared{Pool: c.Pool, Providers: c.Providers, config: c.Engine, state: c.State, events: c.Events, queue: s}
}

func (p Prepared) dependencies() engine.PoolDependencies {
	return engine.PoolDependencies{Queue: p.queue, Providers: p.Providers}
}

// Validate 只做本地预检，不获取租约或访问云平台。
func (p Prepared) Validate() error { return engine.ValidatePool(p.config, p.Pool, p.dependencies()) }

// Apply 增加或更新单池。更新失败保留原版本。
func (p Prepared) Apply(ctx context.Context, c *engine.Controller) (engine.Retirement, error) {
	if c == nil || c.Engine == nil {
		return engine.Retirement{}, errors.New("missing controller")
	}
	return c.ApplyPool(ctx, p.Pool, p.dependencies())
}

// Prepare 核实内置队列连接。Pool.Routing.Queue.Scope 可省略。
func Prepare(ctx context.Context, c Config) (Prepared, error) {
	s, err := pgqueue.OpenScheduler(ctx, c.Queue)
	if err != nil {
		return Prepared{}, err
	}
	if c.Pool.Routing.Queue.Scope == "" {
		c.Pool.Routing.Queue.Scope = s.Admission.Scope()
	}
	return prepared(c, s), nil
}

// PrepareMapped 从已有业务表继承路由。无截止时间时只需 Mapping.Definition。
func PrepareMapped[I, O any](ctx context.Context, c Config, table pgqueue.Table, mapping pgqueue.Mapping[I, O]) (Prepared, error) {
	r := c.Pool.Routing
	if r.Queue.Pool.Namespace != "" && r.Queue.Pool.Namespace != table.Routing.Queue.Pool.Namespace ||
		r.Queue.Pool.Name != "" && r.Queue.Pool.Name != table.Routing.Queue.Pool.Name ||
		r.Queue.Scope != "" && r.Queue.Scope != table.Routing.Queue.Scope ||
		len(r.Routes) > 0 && !slices.Equal(r.Routes, table.Routing.Routes) {
		return Prepared{}, errors.New("conflicting pool and table routes")
	}
	c.Pool.Routing = table.Routing
	s, err := pgqueue.OpenMappedScheduler(ctx, c.Queue, table, mapping)
	if err != nil {
		return Prepared{}, err
	}
	return prepared(c, s), nil
}

// Start 启动控制器和首池。
func (p Prepared) Start(ctx context.Context) (*engine.Controller, error) {
	store, err := pgstate.Open(ctx, p.state)
	if err != nil {
		return nil, err
	}
	return engine.Start(ctx, p.config, engine.Dependencies{Store: store, Events: p.events}, p.Pool, p.dependencies())
}

// Start 一次装配并启动内置队列。
func Start(ctx context.Context, c Config) (*engine.Controller, error) {
	p, err := Prepare(ctx, c)
	if err != nil {
		return nil, err
	}
	return p.Start(ctx)
}

// StartMapped 一次装配并启动已有业务表。
func StartMapped[I, O any](ctx context.Context, c Config, table pgqueue.Table, mapping pgqueue.Mapping[I, O]) (*engine.Controller, error) {
	p, err := PrepareMapped(ctx, c, table, mapping)
	if err != nil {
		return nil, err
	}
	return p.Start(ctx)
}
