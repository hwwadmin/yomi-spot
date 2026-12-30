package txqueue

import (
	"container/list"
	"context"
	"database/sql"
	"sync"
)

// 同一个连接池中的控制锁等待者不能占满所有物理连接。续租与提交查证
// 不需要控制锁，仍直接向 database/sql 借连接。外部使用者不受这里约束。
var controlSlots = struct {
	sync.Mutex
	pools map[*sql.DB]*controlPool
}{pools: make(map[*sql.DB]*controlPool)}

type controlPool struct {
	running, limit int
	waiting        list.List // chan struct{}
}

// 持有 controlSlots 锁。池上限变化只作用于后续放行。
func (p *controlPool) wake(pool *sql.DB) {
	for p.running < p.limit && p.waiting.Len() > 0 {
		p.running++
		close(p.waiting.Remove(p.waiting.Front()).(chan struct{}))
	}
	if p.running == 0 && p.waiting.Len() == 0 {
		delete(controlSlots.pools, pool)
	}
}

func takeControlSlot(ctx context.Context, pool *sql.DB) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	limit := pool.Stats().MaxOpenConnections - 1
	if limit <= 0 {
		return nil, nil
	}
	controlSlots.Lock()
	p := controlSlots.pools[pool]
	if p == nil {
		p = &controlPool{}
		controlSlots.pools[pool] = p
	}
	p.limit = limit
	release := func() {
		controlSlots.Lock()
		p.running--
		p.wake(pool)
		controlSlots.Unlock()
	}
	if p.running < limit && p.waiting.Len() == 0 {
		p.running++
		controlSlots.Unlock()
		return release, nil
	}
	ready := make(chan struct{})
	entry := p.waiting.PushBack(ready)
	p.wake(pool)
	controlSlots.Unlock()
	select {
	case <-ready:
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	case <-ctx.Done():
		controlSlots.Lock()
		select {
		case <-ready:
			p.running--
		default:
			p.waiting.Remove(entry)
		}
		p.wake(pool)
		controlSlots.Unlock()
		return nil, ctx.Err()
	}
}
