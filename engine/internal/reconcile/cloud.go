package reconcile

import (
	"context"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

var ErrUnverified = errors.New("cloud_observation_unverified")

type Cloud struct{ Provider provider.Provider }

// Reconcile 只使用持久身份查证。空清单、归属不明或不完整观测不能释放占位。
func (c Cloud) Reconcile(ctx context.Context, r Pending) (state.Change, error) {
	n, op := r.Node, r.Operation
	var none state.Change
	if c.Provider == nil || n.Owner.Pool != r.Lease.Pool || n.Owner.NodeID == "" || op.NodeID != n.Owner.NodeID || op.ID == "" || n.Phase == state.Ended {
		return none, ErrUnverified
	}
	switch op.Kind {
	case state.Create:
		if op.ID != n.Owner.CreateOperationID {
			return none, ErrUnverified
		}
	case state.Terminate:
		if n.Instance == nil || op.Target == nil || *n.Instance != *op.Target {
			return none, ErrUnverified
		}
	default:
		return none, ErrUnverified
	}
	var inv provider.Inventory
	var err error
	if n.Instance == nil {
		inv, err = c.Provider.Discover(ctx, provider.Filter{Scope: n.Scope, Pool: r.Lease.Pool, CreateOperationID: op.ID})
	} else {
		inv, err = c.Provider.Observe(ctx, []protocol.InstanceID{*n.Instance})
	}
	if err != nil || !inv.Complete || inv.ObservedAt.IsZero() || inv.ObservedAt.Before(n.ObservedAt) || len(inv.Instances) != 1 {
		return none, ErrUnverified
	}
	obs := inv.Instances[0]
	x := obs.Instance
	if obs.Owner == nil || *obs.Owner != n.Owner || x.ID == "" || x.Provider != n.Scope.Provider || x.Account != n.Scope.Account || x.Region != n.Scope.Region || n.Instance != nil && x != *n.Instance {
		return none, ErrUnverified
	}
	switch obs.State {
	case provider.Released:
		n.Phase, n.EndedAt = state.Ended, inv.ObservedAt
		op.Status, op.CompletedAt = provider.Confirmed, inv.ObservedAt
		op.RetryAt = time.Time{}
	case provider.Provisioning, provider.Running, provider.Stopped, provider.Terminating:
		if op.Kind == state.Create {
			if n.Phase == state.Creating || n.Phase == state.Reserved {
				n.Phase = state.Deploying
			}
			if n.CreatedAt.IsZero() {
				n.CreatedAt = obs.CreatedAt
				if n.CreatedAt.IsZero() {
					n.CreatedAt = n.ReservedAt
				}
			}
			op.Status = provider.Confirmed
			if op.CompletedAt.IsZero() {
				op.CompletedAt = inv.ObservedAt
			}
		}
	default:
		return none, ErrUnverified
	}
	n.Instance, n.Observed, n.ObservedAt = &x, obs.State, inv.ObservedAt
	op.UpdatedAt = time.Now()
	return state.Change{Lease: r.Lease, ExpectedRevision: r.Revision, Nodes: []state.Node{n}, Operations: []state.Operation{op}}, nil
}
