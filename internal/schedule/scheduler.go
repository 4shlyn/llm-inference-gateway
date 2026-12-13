// Package schedule controls admission to scarce inference capacity.
package schedule

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

var ErrQueueFull = errors.New("inference queue is full")

type waiterState uint8

const (
	waiterQueued waiterState = iota
	waiterAdmitted
	waiterCanceled
)

type waiter struct {
	ctx   context.Context
	ready chan struct{}
	state waiterState
	elem  *list.Element
}

// Scheduler admits requests in FIFO order while bounding both active and
// waiting work. Its zero value is not usable; construct one with New.
type Scheduler struct {
	mu sync.Mutex

	maxActive int
	maxQueued int
	maxWait   time.Duration
	active    int
	waiting   list.List
}

func New(maxActive, maxQueued int, maxWait time.Duration) (*Scheduler, error) {
	if maxActive < 1 {
		return nil, errors.New("maximum active requests must be positive")
	}
	if maxQueued < 0 {
		return nil, errors.New("maximum queued requests cannot be negative")
	}
	if maxWait <= 0 {
		return nil, errors.New("maximum queue wait must be positive")
	}

	return &Scheduler{
		maxActive: maxActive,
		maxQueued: maxQueued,
		maxWait:   maxWait,
	}, nil
}

// Acquire waits for admission and returns an idempotent release function.
func (s *Scheduler) Acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	if s.active < s.maxActive && s.waiting.Len() == 0 {
		s.active++
		s.mu.Unlock()
		return s.releaseFunc(), nil
	}
	if s.waiting.Len() >= s.maxQueued {
		s.mu.Unlock()
		return nil, ErrQueueFull
	}

	waitCtx, cancel := context.WithTimeout(ctx, s.maxWait)
	defer cancel()
	w := &waiter{
		ctx:   waitCtx,
		ready: make(chan struct{}),
		state: waiterQueued,
	}
	w.elem = s.waiting.PushBack(w)
	s.mu.Unlock()

	select {
	case <-w.ready:
		if err := waitCtx.Err(); err != nil {
			s.cancelWaiter(w)
			return nil, err
		}
		return s.releaseFunc(), nil
	case <-waitCtx.Done():
		s.cancelWaiter(w)
		return nil, waitCtx.Err()
	}
}

func (s *Scheduler) cancelWaiter(w *waiter) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch w.state {
	case waiterQueued:
		s.waiting.Remove(w.elem)
		w.state = waiterCanceled
	case waiterAdmitted:
		s.active--
		w.state = waiterCanceled
	default:
		return
	}

	s.admitLocked()
}

func (s *Scheduler) releaseFunc() func() {
	var once sync.Once
	return func() {
		once.Do(s.release)
	}
}

func (s *Scheduler) release() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.active--
	s.admitLocked()
}

func (s *Scheduler) admitLocked() {
	for s.active < s.maxActive && s.waiting.Len() > 0 {
		front := s.waiting.Front()
		w := front.Value.(*waiter)
		s.waiting.Remove(front)

		if w.ctx.Err() != nil {
			w.state = waiterCanceled
			continue
		}

		w.state = waiterAdmitted
		s.active++
		close(w.ready)
	}
}
