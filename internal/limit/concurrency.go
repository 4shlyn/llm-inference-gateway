package limit

import (
	"context"
	"errors"
)

type Concurrency struct {
	slots chan struct{}
}

func NewConcurrency(max int) (*Concurrency, error) {
	if max < 1 {
		return nil, errors.New("maximum concurrency must be greater than zero")
	}

	return &Concurrency{
		slots: make(chan struct{}, max),
	}, nil
}

func (l *Concurrency) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case l.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Concurrency) Release() {
	<-l.slots
}
