package reconcile

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

type probe struct {
	provider.Provider
	inventory provider.Inventory
}

func (p probe) Discover(context.Context, provider.Filter) (provider.Inventory, error) {
	return p.inventory, nil
}
func (p probe) Observe(context.Context, []protocol.InstanceID) (provider.Inventory, error) {
	return p.inventory, nil
}

func TestOnlyVerifiedObservationChangesState(t *testing.T) {
	pool := protocol.Pool{Namespace: "test", Name: "p"}
	owner := provider.Owner{Pool: pool, NodeID: "node", CreateOperationID: "create"}
	r := Pending{Lease: state.Lease{Pool: pool}, Revision: 3, Node: state.Node{Owner: owner, Scope: provider.Scope{Provider: "cloud", Account: "a", Region: "r"}, Phase: state.Creating}, Operation: state.Operation{Kind: state.Create, NodeID: "node", ID: "create"}}
	x := protocol.InstanceID{Provider: "cloud", Account: "a", Region: "r", ID: "i"}
	obs := provider.Observation{Instance: x, Owner: &owner, State: provider.Running}
	now := time.Now()
	for _, inv := range []provider.Inventory{
		{Complete: true, ObservedAt: now},
		{Instances: []provider.Observation{obs}, ObservedAt: now},
		{Complete: true, ObservedAt: now, Instances: []provider.Observation{obs, obs}},
		{Complete: true, ObservedAt: now, Instances: []provider.Observation{{Instance: x, State: provider.Released}}},
	} {
		c := Cloud{Provider: probe{inventory: inv}}
		if change, err := c.Reconcile(t.Context(), r); err == nil || len(change.Nodes) > 0 {
			t.Fatal("incomplete observation was trusted")
		}
	}
	inv := provider.Inventory{Complete: true, ObservedAt: now, Instances: []provider.Observation{obs}}
	c := Cloud{Provider: probe{inventory: inv}}
	change, err := c.Reconcile(t.Context(), r)
	if err != nil || change.ExpectedRevision != 3 || change.Nodes[0].Phase != state.Deploying || *change.Nodes[0].Instance != x {
		t.Fatal(change, err)
	}
	r.Node = change.Nodes[0]
	r.Node.Phase = state.Terminating
	r.Operation = state.Operation{Kind: state.Terminate, Target: &x, ID: "end", NodeID: "node"}
	change, err = c.Reconcile(t.Context(), r)
	if err != nil || change.Nodes[0].Phase != state.Terminating {
		t.Fatal("running is not released")
	}
	inv.Instances[0].State = provider.Released
	change, err = c.Reconcile(t.Context(), r)
	if err != nil || change.Nodes[0].Phase != state.Ended {
		t.Fatal(change, err)
	}
}
