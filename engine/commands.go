package engine

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// 自动暂停只留在本代内存。必须先确认停领，再发送无许可 Run 触发自检。
func (p *pool) pauseResident(m *member, now time.Time, reason string) {
	m.intent = protocol.Pause
	m.InstalledGrant = nil
	m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Pause}
	m.recheckAt = now.Add(max(p.config.Claims.ResidentResponseTimeout, p.config.Claims.ResidentCheckInterval))
	m.timeoutReason = reason
	p.emit(Event{Code: reason, Worker: m.ID.Worker})
}

func (p *pool) reviewCommands(now time.Time) {
	for _, m := range p.members {
		h := m.Latest
		if h == nil || !m.alive(now, p.policy.HeartbeatTimeout) {
			continue
		}
		ack := h.Applied.Version == m.Issued.Version
		if ack {
			m.unackedSince = time.Time{}
		} else if m.unackedSince.IsZero() {
			m.unackedSince = now
		}
		if m.Issued.Intent == protocol.Drain && !h.Applied.Drained {
			if m.drainSince.IsZero() {
				m.drainSince = now
			}
			if p.config.Spot != nil && m.ID.Worker.Source == protocol.Spot {
				limit := p.config.Spot.Scaling.Windows.DrainTimeout
				if limit == 0 {
					limit = 10 * time.Minute
				}
				if now.Sub(m.drainSince) >= limit && m.timeoutReason != "drain_timeout" {
					m.timeoutReason = "drain_timeout"
					p.emit(Event{Code: m.timeoutReason, Worker: m.ID.Worker})
				}
			}
		} else {
			m.drainSince = time.Time{}
			if m.timeoutReason == "drain_timeout" {
				m.timeoutReason = ""
			}
		}
		if m.intent == protocol.Pause && !m.recheckAt.IsZero() && !now.Before(m.recheckAt) && ack && h.Phase == protocol.Paused && h.Applied.ClaimsStopped {
			m.intent, m.recheckAt, m.timeoutReason = protocol.Run, time.Time{}, ""
			p.emit(Event{Code: "resident_probe", Worker: m.ID.Worker})
		}
		if m.intent != protocol.Run || m.draining {
			continue
		}
		if !ack && now.Sub(m.unackedSince) >= p.policy.CommandTimeout {
			if m.ID.Worker.Source == protocol.Resident {
				p.pauseResident(m, now, "command_timeout")
			} else {
				if m.timeoutReason != "command_timeout" {
					p.emit(Event{Code: "command_timeout", Worker: m.ID.Worker})
				}
				m.timeoutReason = "command_timeout"
			}
		} else if m.ID.Worker.Source == protocol.Spot && !m.checkingSince.IsZero() && now.Sub(m.checkingSince) >= p.policy.OfflineGrace {
			if m.timeoutReason != "health_timeout" {
				p.emit(Event{Code: "health_timeout", Worker: m.ID.Worker})
			}
			m.timeoutReason = "health_timeout"
		} else if ack {
			m.timeoutReason = ""
		}
	}
}
