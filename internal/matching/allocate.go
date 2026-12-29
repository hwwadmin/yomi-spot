package matching

import (
	"errors"
	"slices"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// ValidRoute 中分区、资源类可以使用空的默认值，匹配时仍要求完全相等。
func ValidRoute(r protocol.Route) bool {
	return r.Queue != "" && r.Type.Name != "" && r.Type.InputVersion != "" && r.Type.OutputVersion != ""
}

// Interchangeable 判断已校验的容量能否与整池路由共用一个标量目标。
func Interchangeable(routes []protocol.Route, c protocol.Capacity) bool {
	if len(routes) != len(c.Routes) {
		return false
	}
	for _, l := range c.TypeLimits {
		if l.MaxSlots < c.Slots {
			return false
		}
	}
	for _, r := range c.Routes {
		if !slices.Contains(routes, r) {
			return false
		}
	}
	return true
}

// Free 计算剩余容量。降额前取得的执行仍然有效，超出新限额时不再补领。
func Free(m Member) (protocol.Capacity, error) {
	c := m.Capacity
	if c.Slots < 0 || len(c.Routes) == 0 {
		return protocol.Capacity{}, errors.New("invalid capacity")
	}
	// 最常见的单路由授权校验无需构造两个去重表。
	if len(c.Routes) == 1 && len(c.TypeLimits) == 0 && len(m.Occupied) == 0 && ValidRoute(c.Routes[0]) {
		return c, nil
	}
	routes := make(map[protocol.Route]bool, len(c.Routes))
	types := make(map[protocol.TaskType]bool)
	for _, r := range c.Routes {
		if !ValidRoute(r) || routes[r] {
			return protocol.Capacity{}, errors.New("invalid or duplicate route")
		}
		routes[r] = true
		types[r.Type] = true
	}
	c.TypeLimits = slices.Clone(c.TypeLimits)
	for _, l := range c.TypeLimits {
		if l.MaxSlots < 0 || !types[l.Type] {
			return protocol.Capacity{}, errors.New("invalid or duplicate type limit")
		}
		delete(types, l.Type)
	}
	for _, u := range m.Occupied {
		if !routes[u.Route] || u.Slots < 0 {
			return protocol.Capacity{}, errors.New("invalid route occupancy")
		}
		delete(routes, u.Route)
		c.Slots = max(0, c.Slots-u.Slots)
		for i, l := range c.TypeLimits {
			if l.Type == u.Route.Type {
				c.TypeLimits[i].MaxSlots = max(0, l.MaxSlots-u.Slots)
			}
		}
	}
	return c, nil
}

// Match 按需求顺序增广。每条路径为 需求 → 成员类型 → 成员 → 出口。
// 反向边允许把已分配的任务移到另一成员，但不减少此前需求已获的总数。
func Match(needs []protocol.RouteUsage, members []Member) (Result, error) {
	out := Result{Assigned: make([][]protocol.RouteUsage, len(members))}
	const end = 0
	// 交错的同路由队列段共享一个节点，增广仍按原段顺序进行。
	var routes []protocol.Route
	index := make(map[protocol.Route]int)
	for _, u := range needs {
		if !ValidRoute(u.Route) || u.Slots < 0 {
			return Result{}, errors.New("invalid demand")
		}
		if index[u.Route] == 0 {
			routes = append(routes, u.Route)
			index[u.Route] = len(routes)
		}
	}
	g := make(graph, 1+len(routes)+len(members))
	owner := make([]int, len(g))
	for j, m := range members {
		free, err := Free(m)
		if err != nil {
			return Result{}, err
		}
		node := 1 + len(routes) + j
		g.link(node, end, free.Slots)
		byType := make(map[protocol.TaskType]int)
		for _, r := range free.Routes {
			if _, ok := byType[r.Type]; ok {
				continue
			}
			limit := free.Slots
			for _, l := range free.TypeLimits {
				if l.Type == r.Type {
					limit = min(limit, l.MaxSlots)
				}
			}
			byType[r.Type] = len(g)
			g = append(g, nil)
			owner = append(owner, j)
			g.link(len(g)-1, node, limit)
		}
		for _, r := range free.Routes {
			if i := index[r]; i != 0 {
				g.link(i, byType[r.Type], free.Slots)
			}
		}
	}
	for _, u := range needs {
		for u.Slots > 0 {
			n := g.augment(index[u.Route], end, u.Slots)
			if n == 0 {
				out.Unmatched = append(out.Unmatched, u)
				break
			}
			u.Slots -= n
		}
	}
	for i, r := range routes {
		for _, e := range g[i+1] {
			flow := g[e.to][e.rev].left
			if flow == 0 {
				continue
			}
			j := owner[e.to]
			out.Assigned[j] = append(out.Assigned[j], protocol.RouteUsage{Route: r, Slots: flow})
		}
	}
	return out, nil
}

type edge struct{ to, rev, left int }
type graph [][]edge

func (g graph) link(from, to, n int) {
	g[from] = append(g[from], edge{to, len(g[to]), n})
	g[to] = append(g[to], edge{from, len(g[from]) - 1, 0})
}

// 广度优先寻找最短调整路径，按成员输入顺序打破平局。一次推送整段容量。
func (g graph) augment(start, end, limit int) int {
	prev := make([]int, len(g))
	via := make([]int, len(g))
	prev[start] = start
	queue := []int{start}
	for len(queue) > 0 && prev[end] == 0 {
		v := queue[0]
		queue = queue[1:]
		for i, e := range g[v] {
			if e.left == 0 || prev[e.to] != 0 {
				continue
			}
			prev[e.to], via[e.to] = v, i
			if e.to == end {
				break
			}
			queue = append(queue, e.to)
		}
	}
	if prev[end] == 0 {
		return 0
	}
	for v := end; v != start; v = prev[v] {
		limit = min(limit, g[prev[v]][via[v]].left)
	}
	for v := end; v != start; v = prev[v] {
		e := &g[prev[v]][via[v]]
		e.left -= limit
		g[v][e.rev].left += limit
	}
	return limit
}
