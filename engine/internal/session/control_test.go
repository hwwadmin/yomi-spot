package session

import (
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestSessionValidation(t *testing.T) {
	id := protocol.Session{ID: "s", Generation: 2}
	c := Current{ID: id, Issued: protocol.Command{Session: id, Version: 3}}
	h := protocol.Heartbeat{Session: id, Sequence: 4, Applied: protocol.Acknowledgement{Version: 2}}
	if err := c.Accept(h, time.Now()); err != nil {
		t.Fatal(err)
	}
	h.Sequence++
	for _, change := range []func(*protocol.Heartbeat){
		func(x *protocol.Heartbeat) { x.Session.Generation-- },
		func(x *protocol.Heartbeat) { x.Sequence-- },
		func(x *protocol.Heartbeat) { x.Applied.Version-- },
		func(x *protocol.Heartbeat) { x.Applied.Version = 4 },
		func(x *protocol.Heartbeat) { x.Occupied.Claiming = -1 },
		func(x *protocol.Heartbeat) {
			x.Applied.Drained = true
			x.Applied.ClaimsStopped = true
			x.Occupied.Unresolved++
		},
	} {
		v := h
		change(&v)
		if c.Accept(v, time.Now()) == nil || c.Latest.Sequence != 4 {
			t.Fatal(v)
		}
	}
}

func TestCapacityAndCapabilities(t *testing.T) {
	a := protocol.TaskType{Name: "work", InputVersion: "1", OutputVersion: "1"}
	b := a
	b.InputVersion = "2"
	maximum := protocol.Capacity{Slots: 4, Routes: []protocol.Route{{Queue: "q", Type: a}, {Queue: "q", Type: b}}, TypeLimits: []protocol.TypeLimit{{Type: a, MaxSlots: 2}}}
	offer := protocol.Offer{Types: []protocol.TaskType{a}, Slots: 3, TypeLimits: []protocol.TypeLimit{{Type: a, MaxSlots: 1}}}
	cap, err := Capacity(maximum, offer)
	if err != nil || cap.Slots != 3 || len(cap.Routes) != 1 || cap.TypeLimits[0].MaxSlots != 1 {
		t.Fatal(cap, err)
	}
	offer.Types = append(offer.Types, a)
	if _, err = Capacity(maximum, offer); err == nil {
		t.Fatal("duplicate type")
	}
	native := protocol.ClaimCapabilities{}
	strict := protocol.ClaimCapabilities{Scope: "db", Modes: []protocol.ClaimMode{protocol.AtomicReservation}}
	if !Supports(native, "db", protocol.SingleSource) || Supports(native, "db", protocol.AtomicReservation) || Supports(strict, "wrong", protocol.AtomicReservation) || !Supports(strict, "db", protocol.AtomicReservation) {
		t.Fatal("capability mismatch")
	}
}
