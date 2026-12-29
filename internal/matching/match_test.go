package matching

import (
	"math"
	"reflect"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
)

type usage = protocol.RouteUsage

var a = protocol.Route{Type: protocol.TaskType{Name: "job", InputVersion: "1", OutputVersion: "1"}, Queue: "q", Partition: "a"}
var b = protocol.Route{Type: a.Type, Queue: "q", Partition: "b"}

func member(n int, routes ...protocol.Route) Member {
	return Member{Capacity: protocol.Capacity{Slots: n, Routes: routes}}
}

func TestMatch(t *testing.T) {
	both := member(1, a, b)
	busy := member(2, a)
	busy.Occupied = []usage{{Route: a, Slots: 1}}
	limited := member(2, a, b)
	limited.Capacity.TypeLimits = []protocol.TypeLimit{{Type: a.Type, MaxSlots: 1}}
	version := a
	version.Type.OutputVersion = "2"
	ua, ub := usage{Route: a, Slots: 1}, usage{Route: b, Slots: 1}
	for _, tt := range []struct {
		name     string
		needs    []usage
		members  []Member
		assigned [][]usage
		left     []usage
	}{
		{"reassign", []usage{ua, ub}, []Member{both, member(1, a)}, [][]usage{{ub}, {ua}}, nil},
		{"shared", []usage{ua, ub}, []Member{both}, [][]usage{{ua}}, []usage{ub}},
		{"stable", []usage{ua}, []Member{both, both}, [][]usage{{ua}, nil}, nil},
		{"busy", []usage{{Route: a, Slots: 2}}, []Member{busy}, [][]usage{{ua}}, []usage{ua}},
		{"type limit", []usage{ua, ub}, []Member{limited}, [][]usage{{ua}}, []usage{ub}},
		{"version", []usage{ua}, []Member{member(4, version)}, [][]usage{nil}, []usage{ua}},
		{"large", []usage{{Route: a, Slots: math.MaxInt}}, []Member{member(math.MaxInt-1, a)}, [][]usage{{{Route: a, Slots: math.MaxInt - 1}}}, []usage{ua}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for range 3 {
				r, err := Match(tt.needs, tt.members)
				if err != nil || !reflect.DeepEqual(r.Assigned, tt.assigned) || !reflect.DeepEqual(r.Unmatched, tt.left) {
					t.Fatalf("got %+v, %v", r, err)
				}
			}
		})
	}
}

func TestMatchInvalid(t *testing.T) {
	m := member(2, a)
	for _, bad := range []Member{
		member(-1, a), member(1), member(1, a, a), member(1, protocol.Route{}),
		{Capacity: m.Capacity, Occupied: []usage{{Route: b, Slots: 1}}},
		{Capacity: m.Capacity, Occupied: []usage{{Route: a, Slots: 1}, {Route: a, Slots: 1}}},
		{Capacity: m.Capacity, Occupied: []usage{{Route: a, Slots: -1}}},
	} {
		if _, err := Match(nil, []Member{bad}); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	for _, u := range []usage{{Route: a, Slots: -1}, {Slots: 1}} {
		if _, err := Match([]usage{u}, nil); err == nil {
			t.Fatal("accepted invalid need")
		}
	}
}

func TestInterleavedRangesAndOccupiedTypeLimit(t *testing.T) {
	m := member(4, a, b)
	m.Capacity.TypeLimits = []protocol.TypeLimit{{Type: a.Type, MaxSlots: 3}}
	m.Occupied = []usage{{Route: b, Slots: 1}}
	req := []usage{{Route: a, Slots: 1}, {Route: b, Slots: 1}, {Route: a, Slots: 2}}
	r, err := Match(req, []Member{m})
	if err != nil || !reflect.DeepEqual(r.Assigned[0], req[:2]) || !reflect.DeepEqual(r.Unmatched, req[2:]) {
		t.Fatal(r, err)
	}
	if m.Capacity.TypeLimits[0].MaxSlots != 3 || m.Occupied[0].Slots != 1 || m.Capacity.Slots != 4 {
		t.Fatal("mutated member", m)
	}
	if Interchangeable(m.Capacity.Routes, m.Capacity) || Interchangeable([]protocol.Route{a}, member(1, b).Capacity) {
		t.Fatal("accepted constrained capacity")
	}
}

// 暴力枚举两台机器分别接 A、B 的份数，与按计数增广的结果独立对照。
func TestMatchExhaustive(t *testing.T) {
	for i := 1; i <= 3; i++ {
		for j := 1; j <= 3; j++ {
			var members []Member
			for _, mask := range []int{i, j} {
				m := member(2)
				if mask&1 != 0 {
					m.Capacity.Routes = append(m.Capacity.Routes, a)
				}
				if mask&2 != 0 {
					m.Capacity.Routes = append(m.Capacity.Routes, b)
				}
				members = append(members, m)
			}
			for x := 0; x <= 4; x++ {
				for y := 0; y <= 4; y++ {
					needs := []usage{{Route: a, Slots: x}, {Route: b, Slots: y}}
					before := append([]usage(nil), needs...)
					r, err := Match(needs, members)
					if err != nil || !reflect.DeepEqual(before, needs) {
						t.Fatal(err, needs)
					}
					best := 0
					for p := 0; p <= 2; p++ {
						for q := 0; q <= 2-p; q++ {
							if p > x || q > y || i&1 == 0 && p > 0 || i&2 == 0 && q > 0 {
								continue
							}
							spare := 0
							if j&1 != 0 {
								spare += x - p
							}
							if j&2 != 0 {
								spare += y - q
							}
							best = max(best, p+q+min(2, spare))
						}
					}
					total := 0
					left := map[protocol.Route]int{a: x, b: y}
					for k, rows := range r.Assigned {
						n := 0
						for _, u := range rows {
							n += u.Slots
							left[u.Route] -= u.Slots
						}
						if n > 2 {
							t.Fatal("capacity exceeded")
						}
						total += n
						if members[k].Capacity.Slots != 2 {
							t.Fatal("input changed")
						}
					}
					for _, u := range r.Unmatched {
						left[u.Route] -= u.Slots
					}
					if total != best || left[a] != 0 || left[b] != 0 {
						t.Fatalf("%d %d %d %d: %+v want %d", i, j, x, y, r, best)
					}
				}
			}
		}
	}
}
