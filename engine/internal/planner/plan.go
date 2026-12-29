package planner

import (
	"cmp"
	"slices"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// Default 只读取本轮快照，不持有跨轮状态。
type Default struct{}

func (Default) Plan(in Input) Decision {
	blocked := func(reason string) Decision {
		return Decision{SampleID: in.Demand.SampleID, Blockers: []string{reason}}
	}
	s, reason := readSample(in)
	if reason != "" {
		return blocked(reason)
	}
	if in.Match == nil {
		in.Match = matching.Match
	}
	in.Workers = slices.Clone(in.Workers)
	// 忙的节点优先保留额度，空闲节点优先尝试排空或恢复。
	slices.SortStableFunc(in.Workers, func(a, b Member) int {
		return cmp.Compare(total(in.Demand.Included[b.Admission.Session]), total(in.Demand.Included[a.Admission.Session]))
	})
	current, err := s.fit(in)
	if err != nil {
		return blocked("match_failed")
	}
	d := current.decision
	enough := current.enough(in.MinSpotNodes)
	for i := len(in.Workers) - 1; i >= 0; i-- {
		w := &in.Workers[i]
		a := &w.Admission
		if a.Session.Worker.Source != protocol.Spot {
			continue
		}
		if enough {
			if a.ClaimsStopped {
				if w.RecycleEligible && w.IdleVerified && a.Drained && !nonempty(w.LocalUsage) && !nonempty(in.Demand.Included[a.Session]) {
					d.Recycle = append(d.Recycle, a.Session)
				}
				continue
			}
			if !w.DrainEligible || len(d.Drain) >= in.DrainBudget || s.scalar && !w.IdleVerified && in.Demand.Included[a.Session] == nil {
				continue
			}
		} else if !a.ClaimsStopped || !a.CanResume {
			continue
		}
		// 暂时移出或恢复一台。只保留本轮可行的变动，原决定的收尾量不变。
		a.ClaimsStopped = !a.ClaimsStopped
		trial, err := s.fit(in)
		if err != nil {
			return blocked("match_failed")
		}
		if enough && trial.enough(in.MinSpotNodes) {
			d.Drain = append(d.Drain, a.Session)
		} else if !enough && trial.improves(current, in.MinSpotNodes) {
			d.Resume = append(d.Resume, a.Session)
		} else {
			a.ClaimsStopped = !a.ClaimsStopped
			continue
		}
		current = trial
		if !enough && current.enough(in.MinSpotNodes) {
			break
		}
	}
	if len(d.Drain) > 0 {
		// 待领任务要重新分给保留的会话。整池上限和收尾量继续使用真实样本，
		// 授权事务在确认停领前仍会扣除退出节点已持有的执行。
		d.Quotas = current.decision.Quotas
		for _, id := range d.Drain {
			d.Quotas[id] = SessionQuota{}
		}
	}
	if enough || len(d.Resume) > 0 {
		return d
	}
	if err := purchase(in, current, &d); err != nil {
		return blocked("match_failed")
	}
	return d
}

// purchase 使用同一批未满足需求重算所有在途和拟购容量，避免逐台贪心锁死共享槽。
func purchase(in Input, f fit, d *Decision) error {
	var pending []matching.Member
	for _, p := range in.Pending {
		if p.Capacity != nil {
			pending = append(pending, matching.Member{Capacity: *p.Capacity})
		}
	}
	floor := max(0, d.TargetSlots-f.slots)
	for _, m := range pending {
		floor = max(0, floor-m.Capacity.Slots)
	}
	base := d.MissingByRoute
	match, err := in.Match(base, pending)
	if err != nil {
		return err
	}
	d.MissingByRoute = match.Unmatched
	missing := total(match.Unmatched)
	d.MissingSlots = max(missing, floor)
	warm := in.MinSpotNodes - f.spots - len(pending)
	candidates := slices.Clone(in.Candidates)
	slices.SortStableFunc(candidates, func(a, b Candidate) int { return cmp.Compare(a.Spec.Priority, b.Spec.Priority) })
	for max(warm, missing, floor) > 0 {
		if len(d.Create) >= in.CreateBudget {
			d.Blockers = append(d.Blockers, "create_budget")
			break
		}
		found := false
		for _, c := range candidates {
			m := c.member()
			if missing > 0 {
				trial, err := in.Match(base, append(pending, m))
				if err != nil {
					return err
				}
				n := total(trial.Unmatched)
				if n >= missing {
					continue
				}
				missing = n
			}
			d.Create = append(d.Create, Placement{Scope: c.Scope, CandidateKey: c.Spec.Key})
			pending = append(pending, m)
			floor = max(0, floor-m.Capacity.Slots)
			warm--
			found = true
			break
		}
		if !found {
			d.Blockers = append(d.Blockers, "no_compatible_candidate")
			break
		}
	}
	return nil
}
