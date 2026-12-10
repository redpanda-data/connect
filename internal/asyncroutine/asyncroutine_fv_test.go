// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package asyncroutine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestFV_Finding_P5: a Submit whose send comes after Close closed the
// request channel (a Submit that started while Close ran) gets an error, not
// a panic (send on closed channel).
func TestFV_Finding_P5(t *testing.T) {
	b, err := NewBatcher(1, func(_ context.Context, reqs []int) ([]int, error) { return reqs, nil })
	require.NoError(t, err)
	b.Close()
	require.NotPanics(t, func() {
		_, err = b.Submit(t.Context(), 1)
	})
	require.ErrorIs(t, err, context.Canceled)
}

// TestFV_Finding_P5Ctx: a Submit that waits for a slot of a full request
// channel stops when its context ends.
func TestFV_Finding_P5Ctx(t *testing.T) {
	block := make(chan struct{})
	b, err := NewBatcher(1, func(ctx context.Context, reqs []int) ([]int, error) {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return reqs, nil
	})
	require.NoError(t, err)
	defer b.Close()
	defer close(block)
	go func() { _, _ = b.Submit(context.Background(), 1) }() // the loop takes it and blocks
	go func() { _, _ = b.Submit(context.Background(), 2) }() // fills the channel
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.Submit(ctx, 3)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("Submit ignores its context while the request channel is full")
	}
}

// TestBatcherCloseWakesBlockedSubmit: a Submit that waits for a slot of a
// full request channel when Close starts gets context.Canceled, and Close
// returns.
func TestBatcherCloseWakesBlockedSubmit(t *testing.T) {
	started := make(chan struct{}, 1)
	b, err := NewBatcher(1, func(ctx context.Context, reqs []int) ([]int, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return reqs, nil
	})
	require.NoError(t, err)

	// The context ends with the test, so a failure leaves no goroutine.
	ctx := t.Context()

	go func() { _, _ = b.Submit(ctx, 1) }() // the loop takes it and blocks
	<-started
	go func() { _, _ = b.Submit(ctx, 2) }() // fills the channel
	require.Eventually(t, func() bool { return len(b.requestChan) == 1 }, 5*time.Second, time.Millisecond)

	blocked := make(chan error, 1)
	go func() {
		_, err := b.Submit(ctx, 3)
		blocked <- err
	}()
	time.Sleep(50 * time.Millisecond) // let the third Submit wait for a slot

	closed := make(chan struct{})
	go func() {
		b.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waits for a Submit that waits for a slot")
	}
	select {
	case err := <-blocked:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the Submit that waited for a slot got no answer")
	}
}

// TestBatcherSubmitRacesClose: Submits that run while Close runs do not
// panic, and each gets its response or context.Canceled.
func TestBatcherSubmitRacesClose(t *testing.T) {
	const submitters = 100
	for range 20 {
		b, err := NewBatcher(4, func(_ context.Context, reqs []int) ([]int, error) { return reqs, nil })
		require.NoError(t, err)

		var wg sync.WaitGroup
		begin := make(chan struct{})
		failures := make(chan string, submitters)
		for i := range submitters {
			wg.Go(func() {
				defer func() {
					if r := recover(); r != nil {
						failures <- fmt.Sprintf("Submit panics: %v", r)
					}
				}()
				<-begin
				// Submit until the Batcher refuses, so each goroutine has
				// at least one Submit that comes after Close started.
				for {
					resp, err := b.Submit(context.Background(), i)
					if err != nil {
						if !errors.Is(err, context.Canceled) {
							failures <- fmt.Sprintf("Submit gives %v", err)
						}
						return
					}
					if resp != i {
						failures <- fmt.Sprintf("Submit(%d) gives %d", i, resp)
						return
					}
				}
			})
		}
		close(begin)
		b.Close()
		wg.Wait()
		close(failures)
		for f := range failures {
			t.Error(f)
		}
	}
}
