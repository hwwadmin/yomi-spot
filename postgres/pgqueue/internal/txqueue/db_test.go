package txqueue

import (
	"errors"
	"fmt"
	"testing"
)

type dbError string

func (s dbError) Error() string    { return string(s) }
func (s dbError) SQLState() string { return string(s) }

func TestRetryOnlyKnownAbort(t *testing.T) {
	for _, v := range []struct {
		err  error
		want bool
	}{
		{ErrChanged, true}, {dbError("40001"), true}, {dbError("40P01"), true}, {dbError("23505"), false}, {dbError("08006"), false}, {errors.New("40001"), false}, {ErrStale, false},
	} {
		if Retryable(fmt.Errorf("wrapped: %w", v.err)) != v.want {
			t.Fatal(v.err)
		}
	}
}

func TestLockBusyOnlyForSDKLock(t *testing.T) {
	busy := dbError("55P03")
	if Retryable(busy) || !Retryable(lockError(busy)) || Retryable(lockError(dbError("23505"))) {
		t.Fatal("unexpected lock retry")
	}
}
