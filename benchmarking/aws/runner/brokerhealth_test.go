// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// rpk cluster info, as printed by rpk 26.x against a three-broker cluster.
const clusterInfoThree = `CLUSTER
=======
redpanda.0f7c1f5a-1b2c-4d3e-8f9a-0b1c2d3e4f5a

BROKERS
=======
ID    HOST        PORT
0*    10.42.0.10  9092
1     10.42.1.10  9092
2     10.42.0.11  9092

TOPICS
======
NAME      PARTITIONS  REPLICAS
_schemas  1           3
`

func TestCountClusterBrokers(t *testing.T) {
	require.Equal(t, 3, countClusterBrokers(strings.Split(clusterInfoThree, "\n")))
	two := strings.Replace(clusterInfoThree, "2     10.42.0.11  9092\n", "", 1)
	require.Equal(t, 2, countClusterBrokers(strings.Split(two, "\n")))
	require.Equal(t, 0, countClusterBrokers([]string{"unable to request metadata: dial tcp 10.42.0.10:9092: connect: connection refused"}))
}

// scriptedRPK answers each RunRPK call with the next canned reply.
type scriptedRPK struct {
	replies []rpkReply
	calls   [][]string
}

type rpkReply struct {
	out string
	err error
}

func (s *scriptedRPK) RunRPK(_ context.Context, _ string, args ...string) ([]string, error) {
	s.calls = append(s.calls, args)
	r := s.replies[min(len(s.calls), len(s.replies))-1]
	return strings.Split(r.out, "\n"), r.err
}

func noSleep(context.Context, time.Duration) error { return nil }

// shortSleep stands in for the poll pause: a millisecond, ending early when
// ctx does.
func shortSleep(ctx context.Context, _ time.Duration) error { return sleepCtx(ctx, time.Millisecond) }

func TestWaitForBrokersHealthyAfterRetries(t *testing.T) {
	refused := rpkReply{out: "dial tcp 10.42.0.10:9092: connect: connection refused", err: errors.New("exit status 1")}
	rpk := &scriptedRPK{replies: []rpkReply{refused, refused, {out: clusterInfoThree}}}
	err := waitForBrokers(t.Context(), rpk, "10.42.0.10:9092,10.42.1.10:9092,10.42.0.11:9092", 3, time.Minute, noSleep)
	require.NoError(t, err)
	require.Len(t, rpk.calls, 3)
	require.Equal(t, []string{"cluster", "info"}, rpk.calls[0])
}

func TestWaitForBrokersGivesUpWithTheLastOutput(t *testing.T) {
	two := strings.Replace(clusterInfoThree, "2     10.42.0.11  9092\n", "", 1)
	rpk := &scriptedRPK{replies: []rpkReply{{out: two}}}
	err := waitForBrokers(t.Context(), rpk, "a:9092,b:9092,c:9092", 3, 50*time.Millisecond, shortSleep)
	require.Error(t, err)
	require.Contains(t, err.Error(), "after 50ms")
	require.Contains(t, err.Error(), "2 of 3 brokers")
	require.Contains(t, err.Error(), "10.42.1.10")
	require.Greater(t, len(rpk.calls), 1)
}

// hangingRPK blocks every call until its context ends, as an rpkScript call
// does while it waits for an rpk binary that never arrives.
type hangingRPK struct{ calls int }

func (h *hangingRPK) RunRPK(ctx context.Context, _ string, _ ...string) ([]string, error) {
	h.calls++
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestWaitForBrokersDeadlineCoversAHangingCall(t *testing.T) {
	rpk := &hangingRPK{}
	start := time.Now()
	err := waitForBrokers(t.Context(), rpk, "a:9092", 1, 50*time.Millisecond, shortSleep)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, err.Error(), "no rpk cluster info call finished")
	require.Equal(t, 1, rpk.calls)
}

func TestWaitForBrokersStopsWhenRPKIsMissing(t *testing.T) {
	rpk := &scriptedRPK{replies: []rpkReply{{out: rpkMissingLine + " /usr/local/bin/rpk", err: errors.New("ssm command ended with status Failed")}}}
	err := waitForBrokers(t.Context(), rpk, "a:9092", 1, time.Minute, noSleep)
	require.Error(t, err)
	require.Contains(t, err.Error(), "rpk is not installed on the runner host")
	require.Len(t, rpk.calls, 1)
}

func TestWaitForRPKReady(t *testing.T) {
	rpk := &scriptedRPK{replies: []rpkReply{{out: "rpk version: v26.3.2"}}}
	require.NoError(t, waitForRPK(t.Context(), rpk, "a:9092"))
	require.Equal(t, [][]string{{"version"}}, rpk.calls)
}

func TestWaitForRPKBlamesTheRunnerWhenRPKIsMissing(t *testing.T) {
	rpk := &scriptedRPK{replies: []rpkReply{{out: rpkMissingLine + " /usr/local/bin/rpk", err: errors.New("ssm command ended with status Failed")}}}
	err := waitForRPK(t.Context(), rpk, "a:9092")
	require.Error(t, err)
	require.Contains(t, err.Error(), "runner host check: rpk is not installed")
}

func TestWaitForRPKReportsOtherFailures(t *testing.T) {
	rpk := &scriptedRPK{replies: []rpkReply{{out: "boom", err: errors.New("exit status 2")}}}
	err := waitForRPK(t.Context(), rpk, "a:9092")
	require.Error(t, err)
	require.Contains(t, err.Error(), "rpk version failed")
}

// TestWaitForRPKHasNoDeadlineOfItsOwn checks the rpk wait runs on the
// caller's context, so rpkScript's own 10 minute wait is not cut short.
func TestWaitForRPKHasNoDeadlineOfItsOwn(t *testing.T) {
	var sawDeadline bool
	rpk := rpkFunc(func(ctx context.Context) ([]string, error) {
		_, sawDeadline = ctx.Deadline()
		return []string{"rpk version: v26.3.2"}, nil
	})
	require.NoError(t, waitForRPK(t.Context(), rpk, "a:9092"))
	require.False(t, sawDeadline)
}

type rpkFunc func(context.Context) ([]string, error)

func (f rpkFunc) RunRPK(ctx context.Context, _ string, _ ...string) ([]string, error) { return f(ctx) }

func TestRPKScriptReportsAMissingBinary(t *testing.T) {
	require.Contains(t, rpkScript, `echo "`+rpkMissingLine)
	require.Contains(t, rpkScript, "exit 127")
}

func TestWaitForBrokersStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rpk := &scriptedRPK{replies: []rpkReply{{out: "connection refused", err: errors.New("exit 1")}}}
	err := waitForBrokers(ctx, rpk, "a:9092", 1, time.Minute, func(ctx context.Context, _ time.Duration) error { return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
}

type fakeConsoles map[string]string

func (f fakeConsoles) ConsoleOutput(_ context.Context, id string) (string, error) {
	out, ok := f[id]
	if !ok {
		return "", errors.New("InvalidInstanceID.NotFound")
	}
	return out, nil
}

func TestPrintBrokerBootLogsShowsCloudInitLines(t *testing.T) {
	consoles := fakeConsoles{
		"i-ok": "[    5.2] systemd[1]: Started foo.\r\n[   57.9] cloud-init[2753]: Complete!\r\n",
		"i-bad": "[    5.8] cloud-init[2744]: mkfs.xfs: cannot open /dev/nvme1n1: Device or resource busy\n" +
			"[    5.9] kernel: unrelated\n" +
			"[[0;1;31mFAILED[0m] Failed to start cloud-final.service\n",
	}
	var buf bytes.Buffer
	printBrokerBootLogs(t.Context(), consoles, []string{"i-ok", "i-bad", "i-gone"}, &buf)
	out := buf.String()
	require.Contains(t, out, "broker 0 (i-ok)")
	require.Contains(t, out, "Complete!")
	require.NotContains(t, out, "\r")
	require.NotContains(t, out, "Started foo")
	require.Contains(t, out, "broker 1 (i-bad)")
	require.Contains(t, out, "Device or resource busy")
	require.Contains(t, out, "Failed to start cloud-final")
	require.NotContains(t, out, "unrelated")
	require.Contains(t, out, "broker 2 (i-gone): console output unavailable: InvalidInstanceID.NotFound")
}

func TestBootLogLinesKeepsTheTail(t *testing.T) {
	var b strings.Builder
	for i := range 100 {
		b.WriteString("cloud-init: line ")
		b.WriteString(strings.Repeat("x", i%3))
		b.WriteString("\n")
	}
	require.Len(t, bootLogLines(b.String()), bootLogTail)
}
