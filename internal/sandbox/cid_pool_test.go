package sandbox

import (
	"math"
	"runtime"
	"sync"
	"testing"
)

func TestCIDPoolZeroValueReuseAndConcurrency(t *testing.T) {
	var pool cidPool

	c1, err := pool.acquire()
	if err != nil || c1 != minGuestVsockCID {
		t.Fatalf("first acquire() = (%d, %v), want (%d, nil)", c1, err, minGuestVsockCID)
	}
	c2, err := pool.acquire()
	if err != nil || c2 != minGuestVsockCID+1 {
		t.Fatalf("second acquire() = (%d, %v), want (%d, nil)", c2, err, minGuestVsockCID+1)
	}
	pool.release(c1)
	pool.release(c1)
	pool.release(0)

	c3, err := pool.acquire()
	if err != nil || c3 != c1 {
		t.Fatalf("reused acquire() = (%d, %v), want (%d, nil)", c3, err, c1)
	}
	pool.release(c2)
	pool.release(c3)

	if got := nextGuestVsockCID(math.MaxUint32); got != minGuestVsockCID {
		t.Errorf("nextGuestVsockCID(MaxUint32) = %d, want %d", got, minGuestVsockCID)
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		inFlight = make(map[uint32]bool)
	)
	for range 16 {
		wg.Go(func() {
			for range 50 {
				cid, err := pool.acquire()
				if err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				if cid < minGuestVsockCID {
					t.Errorf("acquire() = %d, want >= %d", cid, minGuestVsockCID)
					return
				}
				mu.Lock()
				if inFlight[cid] {
					t.Errorf("duplicate CID %d in flight", cid)
				}
				inFlight[cid] = true
				mu.Unlock()

				runtime.Gosched()

				mu.Lock()
				delete(inFlight, cid)
				mu.Unlock()
				pool.release(cid)
			}
		})
	}
	wg.Wait()
}
