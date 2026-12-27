package provider

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Poll calls f until it is done, returning its last error.
func Poll(ctx context.Context, every, limit time.Duration, f func() (done bool, err error)) error {
	deadline := time.Now().Add(limit)
	for {
		done, err := f()
		if done || ctx.Err() != nil {
			return errors.Join(err, ctx.Err())
		}
		if time.Now().After(deadline) {
			if err == nil {
				err = errors.New("no change")
			}
			return fmt.Errorf("gave up after %s: %w", limit, err)
		}
		Sleep(ctx, every)
	}
}

func Sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
