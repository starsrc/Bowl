//go:build linux

package vhostblk

import (
	"fmt"
	"testing"
	"time"
)

func TestKickWaiterWakeStopAndFDReuse(t *testing.T) {
	t.Parallel()
	efd := newEventFD(t)

	for round := range 2 {
		t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
			w, err := newKickWaiter(efd)
			if err != nil {
				t.Fatalf("newKickWaiter: %v", err)
			}
			defer w.close()

			if err := signalEventFD(efd); err != nil {
				t.Fatalf("signalEventFD: %v", err)
			}
			kicked, stopped, err := w.wait()
			if err != nil || stopped || !kicked {
				t.Fatalf("wait after kick = (kicked=%v, stopped=%v, err=%v), want (true, false, nil)", kicked, stopped, err)
			}

			started := make(chan struct{})
			done := make(chan struct{})
			var stopKicked, stopStopped bool
			var stopErr error
			go func() {
				defer close(done)
				close(started)
				stopKicked, stopStopped, stopErr = w.wait()
			}()
			<-started
			time.Sleep(15 * time.Millisecond)
			w.stop()

			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				w.stop()
				t.Fatalf("wait did not return within 2s after stop()")
			}
			if stopErr != nil || stopKicked || !stopStopped {
				t.Errorf("wait after stop = (kicked=%v, stopped=%v, err=%v), want (false, true, nil)", stopKicked, stopStopped, stopErr)
			}
		})
	}
}
