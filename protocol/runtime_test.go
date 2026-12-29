package protocol

import "testing"

func TestVersionsAndIsolatedCommand(t *testing.T) {
	if n, ok := (Versions{Min: 1, Max: 3}).Negotiate(Versions{Min: 2, Max: 4}); !ok || n != 3 {
		t.Fatal(n, ok)
	}
	if _, ok := (Versions{Min: 1, Max: 1}).Negotiate(Versions{Min: 2, Max: 4}); ok {
		t.Fatal("incompatible")
	}
	a := Command{Permit: &Permit{Allowance: Allowance{Capacity: Capacity{Routes: []Route{{Queue: "q"}}, TypeLimits: []TypeLimit{{MaxSlots: 1}}}, RouteQuotas: []RouteUsage{{Slots: 1}}}}}
	b := a.Clone()
	b.Permit.Capacity.Routes[0].Queue = "other"
	b.Permit.Capacity.TypeLimits[0].MaxSlots++
	b.Permit.RouteQuotas[0].Slots++
	if a.Permit.Capacity.Routes[0].Queue != "q" || a.Permit.Capacity.TypeLimits[0].MaxSlots != 1 || a.Permit.RouteQuotas[0].Slots != 1 {
		t.Fatal("shared mutable command")
	}
}
