package engine

import (
	"context"
	"errors"
)

// Controller 持有一次嵌入式运行。可直接挂载控制和管理入口，也可继续 ApplyPool。
type Controller struct {
	Engine
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// Start 同步等待首池就绪。失败时等待引擎释放依赖，成功后由宿主取消 ctx 或调用 Close。
func Start(ctx context.Context, config Config, deps Dependencies, pool PoolConfig, bindings PoolDependencies) (*Controller, error) {
	run, cancel := context.WithCancel(ctx)
	c := &Controller{Engine: New(), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		c.err = c.Run(run, config, deps)
	}()
	if _, err := c.ApplyPool(run, pool, bindings); err != nil {
		cancel()
		if cause := c.Wait(); cause != nil && !errors.Is(cause, context.Canceled) {
			return nil, cause
		}
		return nil, err
	}
	return c, nil
}

// Wait 支持多个等待者。返回后才可关闭宿主连接和事件通道。
func (c *Controller) Wait() error { <-c.done; return c.err }
func (c *Controller) Close() error {
	c.cancel()
	if err := c.Wait(); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
