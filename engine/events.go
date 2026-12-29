package engine

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
)

// Event 只承载可公开的运行事实。事件可能丢失，不能用作状态存储或审计凭据。
type Event struct {
	At                                   time.Time
	Pool                                 protocol.Pool
	Code, ReasonCode                     string
	Worker                               protocol.WorkerID
	Phase                                protocol.Phase
	Metrics                              []protocol.Metric
	NodeID                               string
	Status                               provider.OperationStatus
	Failure                              provider.FailureKind
	Create, Drain, Recycle, MissingSlots int
}

func (p *pool) emit(e Event) {
	if p.events == nil {
		return
	}
	e.At = time.Now()
	e.Pool = p.lease.Pool
	select {
	case p.events <- e:
	default:
	}
}

// 单个异常值不应破坏整个池的 JSON 管理响应。
func metricSnapshot(in []protocol.Metric) []protocol.Metric {
	if len(in) == 0 {
		return nil
	}
	out := make([]protocol.Metric, 0, min(16, len(in)))
	for _, v := range in {
		if !v.Valid() {
			continue
		}
		out = append(out, v)
		if len(out) == 16 {
			break
		}
	}
	return out
}
