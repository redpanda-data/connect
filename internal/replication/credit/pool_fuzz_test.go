// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package credit

import (
	"testing"
	"testing/synctest"
)

// poolModel is the expected state of a Pool: how many credits each source
// has out, and how many of them come from its reserve.
type poolModel struct {
	poolCap    int
	reserveCap int
	poolOut    int
	reserveOut []int
	out        []int
}

// FuzzPool plays a random series of Acquire and Release calls on a Pool,
// and compares each result and the state after each call with poolModel.
// The series also has calls that a caller must not make, such as a Release
// with no credit out, to check that the Pool detects them.
//
// The first byte sets the number of sources, the second sets maxPending,
// and each next byte is one call. Its top two bits pick the call:
//
//   - 0 or 1: Acquire.
//   - 2: Acquire with stop closed before the call.
//   - 3: Release.
//
// The other bits pick the source.
//
// The run is in a synctest bubble, so a call that blocks shows at once.
func FuzzPool(f *testing.F) {
	f.Add([]byte{0, 2, 0, 0, 0, 0, 0xc0, 0xc0})
	f.Add([]byte{2, 3, 0, 0, 0, 0, 0, 0, 0, 1, 2, 0xc0, 0xc1})
	f.Add([]byte{1, 0, 0, 1})
	f.Add([]byte{1, 1, 0x80, 0, 0x80})
	f.Add([]byte{1, 1, 0xc0})
	f.Add([]byte{1, 1, 0, 0xc1, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		n := 1 + int(data[0])%4
		maxPending := int(data[1]) % 13
		synctest.Test(t, func(t *testing.T) {
			p := NewPool(n, maxPending)
			m := poolModel{
				poolCap:    max(maxPending, 1),
				reserveOut: make([]int, n),
				out:        make([]int, n),
			}
			m.reserveCap = min(ReserveSize, m.poolCap)
			for step, b := range data[2:] {
				i := int(b&0x3f) % n
				switch b >> 6 {
				case 0, 1:
					m.checkAcquire(t, step, p, i, false)
				case 2:
					m.checkAcquire(t, step, p, i, true)
				case 3:
					m.checkRelease(t, step, p, i)
				}
				m.checkState(t, step, p)
			}
		})
	})
}

// checkAcquire calls Acquire for source i, and checks the result against the
// model. If stopClosed, stop is closed before the call.
func (m *poolModel) checkAcquire(t *testing.T, step int, p Pool, i int, stopClosed bool) {
	t.Helper()
	stop := make(chan struct{})
	if stopClosed {
		close(stop)
	}
	var took, returned bool
	go func() {
		took = p.Acquire(i, stop)
		returned = true
	}()
	synctest.Wait()
	if !returned {
		close(stop)
		synctest.Wait()
		if !returned {
			t.Fatalf("step %d: Acquire(%d) did not return after stop closed", step, i)
		}
	}

	want, blocks := true, false
	switch {
	case stopClosed:
		want = false
	case m.poolOut < m.poolCap:
		m.poolOut++
	case m.reserveOut[i] < m.reserveCap:
		m.reserveOut[i]++
	default:
		want, blocks = false, true
	}
	if want {
		m.out[i]++
	}
	if m.out[i] == 0 && !stopClosed && !took {
		t.Fatalf("step %d: source %d has no credit out, but Acquire did not take one", step, i)
	}
	if took != want {
		t.Fatalf("step %d: Acquire(%d, stop closed: %v) = %v, want %v (blocks: %v)", step, i, stopClosed, took, want, blocks)
	}
}

// checkRelease calls Release for source i, and checks that it does not block.
// With no credit out for source i, Release must panic.
func (m *poolModel) checkRelease(t *testing.T, step int, p Pool, i int) {
	t.Helper()
	var returned, panicked bool
	go func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
			returned = true
		}()
		p.Release(i)
	}()
	synctest.Wait()
	if !returned {
		t.Fatalf("step %d: Release(%d) blocked, with %d credits out for the source", step, i, m.out[i])
	}
	if m.out[i] == 0 {
		if !panicked {
			t.Fatalf("step %d: Release(%d) with no credit out did not panic", step, i)
		}
		return
	}
	if panicked {
		t.Fatalf("step %d: Release(%d) panicked with %d credits out", step, i, m.out[i])
	}
	m.out[i]--
	if m.reserveOut[i] > 0 {
		m.reserveOut[i]--
	} else {
		m.poolOut--
	}
}

// checkState checks that the Pool holds the credits the model expects, and
// that the total stays in its bound.
func (m *poolModel) checkState(t *testing.T, step int, p Pool) {
	t.Helper()
	total := 0
	for i, out := range m.out {
		total += out
		if got := len(p.reserve[i]); got != m.reserveOut[i] {
			t.Fatalf("step %d: reserve %d holds %d credits, want %d", step, i, got, m.reserveOut[i])
		}
	}
	if got := len(p.pool); got != m.poolOut {
		t.Fatalf("step %d: pool holds %d credits, want %d", step, got, m.poolOut)
	}
	if got := p.Out(); got != total {
		t.Fatalf("step %d: Out() = %d, want %d", step, got, total)
	}
	if bound := m.poolCap + len(m.out)*m.reserveCap; total > bound {
		t.Fatalf("step %d: %d credits out, more than the bound %d", step, total, bound)
	}
}
