package protocol

import (
	"crypto/rand"
	"slices"
)

// NewID 生成不含业务数据的启动、会话或请求标识。
func NewID() string { return rand.Text() }

func (v Versions) Negotiate(peer Versions) (uint32, bool) {
	n := min(v.Max, peer.Max)
	return n, v.Min > 0 && peer.Min > 0 && n >= max(v.Min, peer.Min)
}

func (o Occupancy) Empty() bool { return o == (Occupancy{}) }

func (c Capacity) Clone() Capacity {
	c.Routes = slices.Clone(c.Routes)
	c.TypeLimits = slices.Clone(c.TypeLimits)
	return c
}

func (c Command) Clone() Command {
	if c.Permit != nil {
		p := *c.Permit
		p.Capacity = p.Capacity.Clone()
		p.RouteQuotas = slices.Clone(p.RouteQuotas)
		c.Permit = &p
	}
	return c
}
