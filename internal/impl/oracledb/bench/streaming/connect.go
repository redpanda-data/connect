// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	startTimeout = 90 * time.Second
	stopTimeout  = 30 * time.Second
)

// contentsQueryRe matches the log line of one mining window. Every version
// since v4.115.7 logs it, so it is how the windows of all versions are read.
var contentsQueryRe = regexp.MustCompile(`Executing LogMiner query with SCN range \(scn=(\d+) to (\d+)`)

// window is one LogMiner query: the SCN range it read, and when it started.
type window struct {
	at       time.Time
	from, to uint64
}

// connect is the running binary under test.
type connect struct {
	cmd     *exec.Cmd
	sink    net.Listener
	windows []window
	// streaming is closed when the connector starts to stream changes.
	streaming chan struct{}
	// logDone is closed at the end of the log. windows is safe to read then.
	logDone chan struct{}
	exited  chan error
}

// startConnect starts the binary and returns once it streams. Rows arrive on a
// local TCP socket, and led records when each one arrived.
func startConnect(ctx context.Context, o options, led *ledger) (*connect, error) {
	sink, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	logFile, err := os.Create(filepath.Join(o.out, "connect.log"))
	if err != nil {
		sink.Close()
		return nil, err
	}
	c := &connect{
		cmd:       exec.Command(o.bin, "run", o.config),
		sink:      sink,
		streaming: make(chan struct{}),
		logDone:   make(chan struct{}),
		exited:    make(chan error, 1),
	}
	c.cmd.Env = append(os.Environ(), "BENCH_SINK="+sink.Addr().String())
	pr, pw := io.Pipe()
	c.cmd.Stdout, c.cmd.Stderr = pw, pw
	go c.receive(led)
	go c.readLog(pr, logFile)
	if err := c.cmd.Start(); err != nil {
		pw.Close()
		sink.Close()
		return nil, fmt.Errorf("starting %s: %w", o.bin, err)
	}
	go func() {
		err := c.cmd.Wait()
		pw.Close()
		c.exited <- err
	}()

	select {
	case <-c.streaming:
		return c, nil
	case err := <-c.exited:
		sink.Close()
		return nil, fmt.Errorf("connect exited before it streamed (%v): see connect.log", err)
	case <-time.After(startTimeout):
		err = fmt.Errorf("connect did not stream within %s: see connect.log", startTimeout)
	case <-ctx.Done():
		err = ctx.Err()
	}
	c.kill()
	return nil, err
}

func (c *connect) receive(led *ledger) {
	for {
		conn, err := c.sink.Accept()
		if err != nil {
			return // the listener is closed
		}
		go func() {
			defer conn.Close()
			sc := bufio.NewScanner(conn)
			sc.Buffer(nil, 16<<20)
			for sc.Scan() {
				led.deliver(time.Now(), sc.Bytes())
			}
		}()
	}
}

// readLog keeps the whole log in connect.log and prints what is above debug
// level, which has the stats that the bench helper reads.
func (c *connect) readLog(r io.Reader, file io.WriteCloser) {
	defer close(c.logDone)
	defer file.Close()
	started := false
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		_, _ = io.WriteString(file, line)
		if !strings.Contains(line, "level=debug") {
			fmt.Print(line)
		}
		if m := contentsQueryRe.FindStringSubmatch(line); m != nil {
			w := window{at: time.Now()}
			w.from, _ = strconv.ParseUint(m[1], 10, 64)
			w.to, _ = strconv.ParseUint(m[2], 10, 64)
			c.windows = append(c.windows, w)
		}
		if !started && strings.Contains(line, "Starting streaming change events") {
			started = true
			close(c.streaming)
		}
		if err != nil {
			return
		}
	}
}

// stop ends the binary the way an operator does. It fails if the binary had
// already exited, because the run then measured only a part of the load.
func (c *connect) stop() error {
	select {
	case err := <-c.exited:
		return fmt.Errorf("connect exited during the run (%v): see connect.log", err)
	default:
	}
	defer c.kill()
	if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-c.logDone:
		return nil
	case <-time.After(stopTimeout):
		return errors.New("connect did not stop: see connect.log")
	}
}

func (c *connect) kill() {
	_ = c.cmd.Process.Kill()
	c.sink.Close()
}

// miningStats describes the LogMiner windows of a run.
type miningStats struct {
	Windows int `json:"windows"`
	// RedoReadMB is the redo in the SCN ranges of all windows, estimated from
	// the average redo per SCN of the run.
	RedoReadMB float64 `json:"redo_read_mb"`
	// RedoReadAgainMB is the part of RedoReadMB that an earlier window had in
	// its range too.
	RedoReadAgainMB float64 `json:"redo_read_again_mb"`
	// LongestGapSeconds is the longest time from the start of one window to
	// the start of the next.
	LongestGapSeconds float64 `json:"longest_gap_seconds"`
}

// mining summarises the windows that started between two positions. Call it
// after stop.
func (c *connect) mining(before, after redoPosition) miningStats {
	mbPerSCN := float64(after.redoBytes-before.redoBytes) / 1e6 / float64(after.scn-before.scn)
	var s miningStats
	var last window
	for _, w := range c.windows {
		if w.at.After(before.at) && w.at.Before(after.at) {
			s.Windows++
			s.RedoReadMB += float64(w.to-w.from) * mbPerSCN
			if w.from < last.to {
				s.RedoReadAgainMB += float64(last.to-w.from) * mbPerSCN
			}
			if !last.at.IsZero() {
				s.LongestGapSeconds = max(s.LongestGapSeconds, w.at.Sub(last.at).Seconds())
			}
		}
		last = w
	}
	return s
}
