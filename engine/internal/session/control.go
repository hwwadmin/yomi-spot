package session

import (
	"errors"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

var ErrInvalid = errors.New("invalid worker session or message")

func Supports(c protocol.ClaimCapabilities, scope protocol.QueueScope, mode protocol.ClaimMode) bool {
	if c.Scope != "" && c.Scope != scope {
		return false
	}
	if mode == protocol.SingleSource && len(c.Modes) == 0 {
		return !c.Buffered
	}
	return c.Scope == scope && slices.Contains(c.Modes, mode)
}

// Capacity 将实际绑定的处理器、本地并发与登记上限取交集。
func Capacity(maximum protocol.Capacity, offer protocol.Offer) (protocol.Capacity, error) {
	if offer.Slots <= 0 || offer.MaxPrefetch < 0 || len(offer.Types) == 0 {
		return protocol.Capacity{}, ErrInvalid
	}
	c := protocol.Capacity{Slots: min(maximum.Slots, offer.Slots)}
	for _, r := range maximum.Routes {
		if slices.Contains(offer.Types, r.Type) {
			c.Routes = append(c.Routes, r)
		}
	}
	if len(c.Routes) == 0 {
		return c, ErrInvalid
	}
	for i, t := range offer.Types {
		if t.Name == "" || t.InputVersion == "" || t.OutputVersion == "" || slices.Contains(offer.Types[:i], t) {
			return c, ErrInvalid
		}
		if !slices.ContainsFunc(c.Routes, func(r protocol.Route) bool { return r.Type == t }) {
			continue
		}
		n := c.Slots
		for _, limits := range [][]protocol.TypeLimit{maximum.TypeLimits, offer.TypeLimits} {
			for _, l := range limits {
				if l.Type == t {
					n = min(n, l.MaxSlots)
				}
			}
		}
		if n < c.Slots {
			c.TypeLimits = append(c.TypeLimits, protocol.TypeLimit{Type: t, MaxSlots: n})
		}
	}
	for _, l := range offer.TypeLimits {
		if l.MaxSlots < 0 || !slices.Contains(offer.Types, l.Type) {
			return c, ErrInvalid
		}
	}
	return c, nil
}

func (c *Current) Accept(h protocol.Heartbeat, at time.Time) error {
	if c.ID != h.Session || h.Sequence == 0 || c.Latest != nil && (h.Sequence <= c.Latest.Sequence || h.Applied.Version < c.Latest.Applied.Version) || h.Applied.Version > c.Issued.Version ||
		h.Applied.Drained && (!h.Applied.ClaimsStopped || !h.Occupied.Empty()) || h.Phase == protocol.Drained && !h.Applied.Drained {
		return ErrInvalid
	}
	o := h.Occupied
	if min(o.Claiming, o.Prefetched, o.Executing, o.Releasing, o.Committing, o.Unresolved) < 0 {
		return ErrInvalid
	}
	h.Usage = slices.Clone(h.Usage)
	h.Offer.TypeLimits = slices.Clone(h.Offer.TypeLimits)
	h.Offer.Types = slices.Clone(h.Offer.Types)
	// 采集值由宿主监控入口消费。会话只保存调度需要的事实。
	h.Metrics = nil
	if h.Interruption != nil {
		v := *h.Interruption
		h.Interruption = &v
	}
	c.Latest = &h
	c.ReceivedAt = at
	return nil
}
