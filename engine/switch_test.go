package engine

import (
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestQueueSwitchEvidence(t *testing.T) {
	now := time.Now()
	pool := protocol.Pool{Namespace: "test", Name: "cpu"}
	w := QueueSwitch{From: protocol.QueueRef{Pool: pool, Scope: "a"}, To: protocol.QueueRef{Pool: pool, Scope: "b"}, OperationID: "new", CheckedAt: now.Add(-time.Second), ValidUntil: now.Add(time.Second), ClaimsStopped: true, SubmissionsClosed: true}
	if w.valid(now) {
		t.Fatal("missing evidence")
	}
	w.Drained = &QueueBacklog{Complete: true}
	if !w.valid(now) || w.valid(w.ValidUntil) {
		t.Fatal("validity")
	}
	w.Drained.Unresolved = 1
	if w.valid(now) {
		t.Fatal("unresolved")
	}
	w.Handoff = &HandoffReceipt{ReceiptID: "transfer", AcceptedAt: now, Transferred: QueueBacklog{Complete: true, Deferred: 9}}
	if w.valid(now) {
		t.Fatal("two proofs")
	}
	w.Drained = nil
	if !w.valid(now) {
		t.Fatal("handoff")
	}
	w.Handoff.Transferred.Active = -1
	if w.valid(now) {
		t.Fatal("invalid counts")
	}
}
