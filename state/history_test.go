package state

import (
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
)

func TestApplySessionArchiveOptIn(t *testing.T) {
	r := protocol.WorkerID{ID: "a", Source: protocol.Resident}
	other := Session{ID: protocol.Session{Worker: protocol.WorkerID{ID: "b", Source: protocol.Resident}, Generation: 1}}
	spot := Session{ID: protocol.Session{Worker: protocol.WorkerID{ID: "a", Source: protocol.Spot}, Generation: 1}}
	first := Session{ID: protocol.Session{Worker: r, Generation: 1}}
	second := Session{ID: protocol.Session{Worker: r, Generation: 2}}
	for _, compact := range []bool{false, true} {
		third := Session{ID: protocol.Session{Worker: r, Generation: 3}, DepartedAt: time.Unix(123, 0)}
		s := Snapshot{LatestResidentOnly: compact}
		s.Apply(Change{Sessions: []Session{first, other, spot}})
		s.Apply(Change{Sessions: []Session{third, second}})
		third.CommandVersion = 2
		s.Apply(Change{Sessions: []Session{third}})
		s.Apply(Change{Sessions: []Session{first}})
		want := []Session{first, other, spot, third, second}
		if compact {
			want = []Session{other, spot, third}
		}
		if !slices.Equal(s.Sessions, want) {
			t.Fatalf("compact=%t got %+v want %+v", compact, s.Sessions, want)
		}
	}
}

func TestApplyResidentMaintenance(t *testing.T) {
	s := Snapshot{Revision: 5}
	c := Change{ResidentMaintenance: map[string]bool{"a": true, "b": true}}
	s.Apply(c)
	delete(c.ResidentMaintenance, "b")
	s.Apply(Change{Pause: &Pause{Claims: true}})
	s.Apply(Change{ResidentMaintenance: map[string]bool{"a": false}})
	if !s.ResidentMaintenance["b"] || len(s.ResidentMaintenance) != 1 || !s.Pause.Claims || s.Revision != 5 {
		t.Fatal(s)
	}
}

func TestPruneProtectsRecoveryAndFailureBudget(t *testing.T) {
	now := time.Now()
	s := Snapshot{}
	for _, id := range []string{"past", "ok", "failure", "blocked", "active", "cooldown", "new"} {
		n := Node{Owner: provider.Owner{NodeID: id, CreateOperationID: id}, Phase: Ended, EndedAt: now.Add(-3 * time.Hour)}
		o := Operation{NodeID: id, ID: id, Kind: Create, LaunchedDeploymentID: "v1"}
		switch id {
		case "ok":
			n.ReadyAt = now.Add(-4 * time.Hour)
		case "past", "failure":
			n.AnomalyCode = "deployment_timeout"
		case "active":
			n.Phase = Ready
		case "cooldown":
			o.RetryAt = now.Add(time.Hour)
		case "new":
			n.EndedAt = now
		}
		s.Nodes = append(s.Nodes, n)
		s.Operations = append(s.Operations, o)
		s.Purchases = append(s.Purchases, Purchase{OperationID: id, At: n.EndedAt})
	}
	for _, id := range []string{"past", "blocked"} {
		sid := protocol.Session{Worker: protocol.WorkerID{ID: id, Source: protocol.Spot}}
		s.Sessions = append(s.Sessions, Session{ID: sid, InvalidatedAt: now})
		n := Notification{ID: id, Session: sid}
		if id == "past" {
			n.DeliveredAt = now
		}
		s.Notifications = append(s.Notifications, n)
	}
	s.Sessions = append(s.Sessions, Session{ID: protocol.Session{Worker: protocol.WorkerID{ID: "past", Source: protocol.Resident}}})
	change := Change{PruneEndedBefore: now.Add(-time.Hour)}
	s.Apply(change)
	s.Apply(change)
	if len(s.Nodes) != 5 || s.Nodes[0].Owner.NodeID != "failure" || len(s.Operations) != 5 || len(s.Purchases) != 5 || len(s.Notifications) != 1 || s.Notifications[0].ID != "blocked" || len(s.Sessions) != 2 {
		t.Fatal(s)
	}
}
