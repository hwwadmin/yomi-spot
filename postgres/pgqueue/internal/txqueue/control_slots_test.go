package txqueue

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"testing/synctest"
)

// 两个队列换代期间可共享同一物理池。阻塞的控制操作归还名额前，
// 取消队首不得泄漏名额，扩容后等候者仍按顺序进入。
func TestRecoveryControlPoolCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := sql.OpenDB(stalledConnector{})
		defer pool.Close()
		pool.SetMaxOpenConns(3)
		take := func() func() {
			r, err := takeControlSlot(t.Context(), pool)
			if err != nil || r == nil {
				t.Fatal("slot unavailable", err)
			}
			return r
		}
		x, y := take(), take()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := make(chan error, 1)
		go func() {
			r, err := takeControlSlot(ctx, pool)
			if r != nil {
				r()
				t.Error("canceled slot granted")
			}
			canceled <- err
		}()
		synctest.Wait()
		queued := make(chan func(), 1)
		go func() {
			r, err := takeControlSlot(t.Context(), pool)
			if err != nil {
				t.Error(err)
			}
			queued <- r
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if !errors.Is(<-canceled, context.Canceled) || len(queued) != 0 {
			t.Fatal("wrong handoff")
		}
		pool.SetMaxOpenConns(4)
		z := make(chan func(), 1)
		go func() {
			r, err := takeControlSlot(t.Context(), pool)
			if err != nil {
				t.Error(err)
			}
			z <- r
		}()
		synctest.Wait()
		if len(queued) != 1 || len(z) != 0 {
			t.Fatal("pending waiter bypassed on resize")
		}
		x()
		synctest.Wait()
		(<-z)()
		(<-queued)()
		y()
		controlSlots.Lock()
		defer controlSlots.Unlock()
		if controlSlots.pools[pool] != nil {
			t.Fatal("pool retained after drain")
		}
	})
}
