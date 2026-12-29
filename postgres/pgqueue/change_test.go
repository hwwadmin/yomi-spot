package pgqueue

import (
	"testing"
	"time"
)

func TestMissingRowUpdateAndHistoryDuration(t *testing.T) {
	m := new(TableManager)
	if _, err := m.Restart(t.Context(), "x", 1, nil); err == nil {
		t.Fatal("missing update")
	}
	now := time.Now()
	a := AttemptInfo{EndedAt: now}
	if a.Duration() != 0 {
		t.Fatal(a.Duration())
	}
	a.StartedAt = now.Add(-time.Second)
	if a.Duration() != time.Second {
		t.Fatal(a.Duration())
	}
	a.EndedAt = time.Time{}
	if a.Duration() != 0 {
		t.Fatal(a.Duration())
	}
}

func TestRequestBindingAndAffected(t *testing.T) {
	m := new(TableManager)
	first := m.WithRequest("one", "a")
	other := m.WithRequest("two", "b")
	if m.request != nil || first.request.id != "one" || other.request.params != "b" {
		t.Fatal("request mutated manager")
	}
	result, err := Affected(2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := result.RowsAffected(); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if _, ok, err := m.Receipt(t.Context(), ""); err == nil || ok {
		t.Fatal("empty receipt key")
	}
	if _, err := m.RunningByWorker(t.Context(), nil, 0, 1); err == nil {
		t.Fatal("empty worker filter")
	}
}
