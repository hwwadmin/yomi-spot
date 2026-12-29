//go:build linux || darwin || windows

package worker

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type countedClaims struct {
	minimal
	calls atomic.Int32
}

func (s *countedClaims) Claim(ctx context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	s.calls.Add(1)
	return s.minimal.Claim(ctx, r)
}

func TestSpaceStopsClaimsAndRecovers(t *testing.T) {
	root := filepath.Join(t.TempDir(), "work")
	if hasSpace(root, 1) {
		t.Fatal("missing work directory")
	}
	synctest.Test(t, func(t *testing.T) {
		src, ctl := &countedClaims{}, &control{}
		done := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b := Bind(number, func(ctx context.Context, n int) (int, error) {
			x := ctx.(ExecutionContext).Execution()
			if x.WorkerID.ID != "one" || x.WorkDir == "" || x.AttemptID != "attempt" {
				t.Error(x)
			}
			return n * n, nil
		})
		b.NeedsWorkDir = true
		go func() {
			done <- New().Run(ctx, Bindings{Tasks: src, Control: ctl, Handlers: []Binding{b}, Config: Config{Source: protocol.Resident, ResidentID: "one", Pool: protocol.Pool{Namespace: "test", Name: "pool"}, Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}, WorkRoot: root, MinFreeBytes: 1}})
		}()
		time.Sleep(35 * time.Millisecond)
		synctest.Wait()
		if src.calls.Load() != 0 {
			t.Fatal("claimed without working storage")
		}
		if err := os.Mkdir(root, 0700); err != nil {
			t.Fatal(err)
		}
		if !hasSpace(root, 1) || hasSpace(root, ^uint64(0)) {
			t.Fatal("wrong available bytes")
		}
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		ctl.stop.Store(true)
		if err := <-done; err != nil || string(src.result.Output) != "25" {
			t.Fatal(err, src.result)
		}
		if len(ctl.messages) == 0 || ctl.messages[0].ReasonCode != "workdir_space" {
			t.Fatal(ctl.messages)
		}
	})
}
