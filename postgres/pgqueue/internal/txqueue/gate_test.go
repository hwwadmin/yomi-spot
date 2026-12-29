package txqueue

import (
	"context"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestGateIsolationAndCanceledWaiter(t *testing.T) {
	key := writerKey{queue: protocol.QueueRef{Scope: "one"}}
	release, err := key.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := key.acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	other := key
	other.queue.Scope = "two"
	done, err := other.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	done()
	release()
	writers.Lock()
	defer writers.Unlock()
	if writers.byPool[key] != nil || writers.byPool[other] != nil {
		t.Fatal("gate retained")
	}
}

func TestSharedExecutionGate(t *testing.T) {
	key := writerKey{}
	one, err := key.enter(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	two, err := key.enter(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	one()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = key.acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	two()
	end, err := key.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	end()
	writers.Lock()
	defer writers.Unlock()
	if writers.byPool[key] != nil {
		t.Fatal("gate retained")
	}
}
