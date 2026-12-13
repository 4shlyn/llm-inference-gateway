package schedule

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSchedulerAdmitsWaitingRequestsInFIFOOrder(t *testing.T) {
	t.Parallel()

	scheduler := newTestScheduler(t, 1, 2, time.Second)
	releaseActive, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire active permit: %v", err)
	}

	type admission struct {
		id      int
		release func()
	}
	admitted := make(chan admission, 2)
	for id := 1; id <= 2; id++ {
		id := id
		go func() {
			release, err := scheduler.Acquire(context.Background())
			if err != nil {
				return
			}
			admitted <- admission{id: id, release: release}
		}()
		waitForQueued(t, scheduler, id)
	}

	releaseActive()
	first := <-admitted
	if first.id != 1 {
		t.Fatalf("first admitted request = %d, want 1", first.id)
	}
	select {
	case second := <-admitted:
		t.Fatalf("request %d admitted before the first waiter released capacity", second.id)
	case <-time.After(20 * time.Millisecond):
	}

	first.release()
	second := <-admitted
	if second.id != 2 {
		t.Fatalf("second admitted request = %d, want 2", second.id)
	}
	second.release()
}

func TestSchedulerRejectsWhenQueueIsFull(t *testing.T) {
	t.Parallel()

	scheduler := newTestScheduler(t, 1, 1, time.Second)
	release, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire active permit: %v", err)
	}
	defer release()

	waitingDone := make(chan error, 1)
	go func() {
		waitingRelease, err := scheduler.Acquire(context.Background())
		if err == nil {
			waitingRelease()
		}
		waitingDone <- err
	}()
	waitForQueued(t, scheduler, 1)

	if _, err := scheduler.Acquire(context.Background()); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("error = %v, want ErrQueueFull", err)
	}
	release()
	if err := <-waitingDone; err != nil {
		t.Fatalf("waiting request: %v", err)
	}
}

func TestSchedulerRemovesCanceledWaiter(t *testing.T) {
	t.Parallel()

	scheduler := newTestScheduler(t, 1, 1, time.Second)
	release, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire active permit: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	waitingDone := make(chan error, 1)
	go func() {
		_, err := scheduler.Acquire(ctx)
		waitingDone <- err
	}()
	waitForQueued(t, scheduler, 1)
	cancel()

	if err := <-waitingDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	waitForQueued(t, scheduler, 0)
}

func TestSchedulerLimitsQueueWait(t *testing.T) {
	t.Parallel()

	scheduler := newTestScheduler(t, 1, 1, 10*time.Millisecond)
	release, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire active permit: %v", err)
	}
	defer release()

	if _, err := scheduler.Acquire(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
}

func TestSchedulerReleaseIsIdempotent(t *testing.T) {
	t.Parallel()

	scheduler := newTestScheduler(t, 1, 0, time.Second)
	release, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire first permit: %v", err)
	}
	release()
	release()

	secondRelease, err := scheduler.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire second permit: %v", err)
	}
	defer secondRelease()
	if _, err := scheduler.Acquire(context.Background()); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("error = %v, want ErrQueueFull while second permit is active", err)
	}
}

func TestNewSchedulerValidatesConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		active int
		queued int
		wait   time.Duration
	}{
		{name: "zero active", queued: 1, wait: time.Second},
		{name: "negative queue", active: 1, queued: -1, wait: time.Second},
		{name: "zero wait", active: 1, queued: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := New(test.active, test.queued, test.wait); err == nil {
				t.Fatal("New error = nil, want an error")
			}
		})
	}
}

func newTestScheduler(t *testing.T, active, queued int, wait time.Duration) *Scheduler {
	t.Helper()

	scheduler, err := New(active, queued, wait)
	if err != nil {
		t.Fatalf("create scheduler: %v", err)
	}
	return scheduler
}

func waitForQueued(t *testing.T, scheduler *Scheduler, want int) {
	t.Helper()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		scheduler.mu.Lock()
		got := scheduler.waiting.Len()
		scheduler.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queued requests did not reach %d", want)
}
