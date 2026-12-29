package pgqueue

import (
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestSharedWatchMembership(t *testing.T) {
	k := watchKey{ref: protocol.QueueRef{Scope: "a"}}
	id := protocol.Session{ID: "session"}
	b, leave := k.join(id)
	other, leave2 := k.join(id)
	if b != other || b.members[id] != 2 {
		t.Fatal("watch group not shared")
	}
	leave()
	b.wake.Store(false)
	k.notify(task.ExecutionID{Session: id})
	if !b.wake.Load() || b.members[id] != 1 || len(b.recent) != 1 {
		t.Fatal("reference lost")
	}
	leave2()
	watches.Lock()
	defer watches.Unlock()
	if watches.groups[k] != nil {
		t.Fatal("watch group leaked")
	}
}
