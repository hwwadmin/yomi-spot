package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

type registrationControl struct {
	Control
	call func(context.Context, protocol.Registration) (protocol.Registered, error)
}

func (c registrationControl) Register(ctx context.Context, r protocol.Registration) (protocol.Registered, error) {
	return c.call(ctx, r)
}

func TestRegistrationRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if _, err := timing(Timing{RegistrationTimeout: -1}); err == nil {
			t.Fatal("negative budget accepted")
		}
		cfg, _ := timing(Timing{RegistrationTimeout: 8 * time.Second})
		reg := protocol.Registration{BootID: "boot"}
		healthy := func(context.Context) (*protocol.Interruption, error) { return nil, nil }
		calls := 0
		ctrl := registrationControl{call: func(ctx context.Context, r protocol.Registration) (protocol.Registered, error) {
			calls++
			if r.BootID != reg.BootID {
				t.Fatal("boot changed")
			}
			if calls <= 6 {
				return protocol.Registered{}, protocol.ErrUnavailable
			}
			return protocol.Registered{Session: protocol.Session{BootID: r.BootID}}, nil
		}}
		got, err := register(t.Context(), ctrl, cfg, reg, healthy)
		if err != nil || calls != 7 || got.Session.BootID != "boot" {
			t.Fatal(got, calls, err)
		}
		calls = 0
		ctrl.call = func(context.Context, protocol.Registration) (protocol.Registered, error) {
			calls++
			return protocol.Registered{}, errors.New("denied")
		}
		if _, err = register(t.Context(), ctrl, cfg, reg, healthy); err == nil || calls != 1 {
			t.Fatal("retried a rejection", calls)
		}
		ctrl.call = func(context.Context, protocol.Registration) (protocol.Registered, error) {
			return protocol.Registered{}, protocol.ErrUnavailable
		}
		if _, err = register(t.Context(), ctrl, cfg, reg, func(context.Context) (*protocol.Interruption, error) { return nil, ErrInterrupted }); !errors.Is(err, ErrInterrupted) {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err = register(t.Context(), ctrl, cfg, reg, healthy); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != cfg.RegistrationTimeout {
			t.Fatal(time.Since(start), err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err = register(ctx, ctrl, cfg, reg, healthy); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
