package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type uncertainSource struct {
	minimal
	decision task.Decision
}

func (s *uncertainSource) Commit(context.Context, task.Completion) (task.Decision, error) {
	return task.Unknown, errors.New("secret detail")
}
func (s *uncertainSource) ResolveCommit(context.Context, task.ExecutionID) (task.Decision, error) {
	return s.decision, nil
}

func TestExecutionEventsAndWorkRoot(t *testing.T) {
	for _, d := range []task.Decision{task.Applied, task.Lost} {
		t.Run(string(d), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "secret", "root")
			synctest.Test(t, func(t *testing.T) {
				s, c := &uncertainSource{decision: d}, &control{}
				events := make(chan Event, 10)
				handler := Bind(number, func(ctx context.Context, n int) (int, error) {
					x := ctx.(ExecutionContext).Execution()
					if filepath.Dir(x.WorkDir) != root {
						t.Errorf("unexpected directory %q", x.WorkDir)
					}
					return n * n, nil
				})
				handler.NeedsWorkDir = true
				done := make(chan error, 1)
				go func() {
					done <- New().Run(t.Context(), Bindings{Config: Config{Pool: protocol.Pool{Namespace: "test", Name: "pool"}, Source: protocol.Resident, ResidentID: "one", WorkRoot: root, CreateWorkRoot: true, Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}}, Control: c, Tasks: s, Handlers: []Binding{handler}, Events: events})
				}()
				time.Sleep(75 * time.Millisecond)
				synctest.Wait()
				c.stop.Store(true)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				close(events)
				var codes []string
				for ev := range events {
					raw, _ := json.Marshal(ev)
					if strings.Contains(string(raw), "secret") || ev.TaskID != "t" || ev.AttemptID != "attempt" || ev.At.IsZero() {
						t.Fatal(string(raw))
					}
					if ev.Code == "committed" && ev.Outcome != "" {
						t.Fatal("guessed final outcome")
					}
					codes = append(codes, ev.Code)
				}
				last := "committed"
				if d == task.Lost {
					last = "ownership_lost"
				}
				if !slices.Equal(codes, []string{"started", "handler_finished", "commit_error", "commit_unknown", last}) {
					t.Fatal(codes)
				}
			})
			entries, err := os.ReadDir(root)
			if err != nil || len(entries) != 0 {
				t.Fatal(entries, err)
			}
		})
	}
}

func TestWorkRootProbeAndEventOverflow(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "secret")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if probeRoot(file) != "workdir_unavailable" || probeRoot(root) != "" {
		t.Fatal("unexpected probe")
	}
	if err := createRoot(file); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal(err)
	}
	full := make(chan Event, 1)
	emit(full, "first", task.Execution{}, "")
	emit(full, "second", task.Execution{}, "")
	if (<-full).Code != "first" {
		t.Fatal("overflow replaced earlier event")
	}
}
