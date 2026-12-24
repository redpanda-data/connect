// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
)

// Broker health: the brokers boot from cloud-init (terraform/modules/redpanda
// user-data.tftpl) and nothing else checks they came up. With
// empty_seed_starts_cluster: false a new cluster forms only once every seed is
// up, so one broker whose boot script failed leaves all of them refusing
// connections, and the run used to fail later with a bare "connection
// refused" (2026-12-18: one broker's mkfs.xfs hit "Device or resource busy").
const (
	// brokerHealthTimeout is how long the runner waits for the cluster before
	// giving up, rpk calls included: one deadline covers the whole wait, so a
	// call that hangs is cancelled at it too. It starts only once waitForRPK
	// has seen rpk on the runner host, which can take minutes after boot
	// (a --binary run skips the Connect build that would otherwise cover it).
	// A normal broker boot takes 2-3 minutes after the apply returns.
	brokerHealthTimeout = 5 * time.Minute
	// brokerHealthPoll is the pause between rpk cluster info calls.
	brokerHealthPoll = 10 * time.Second
	// bootLogTail is how many cloud-init lines printBrokerBootLogs keeps per
	// broker: enough to show the step that failed.
	bootLogTail = 40
)

// brokerRow matches a broker line of rpk cluster info's BROKERS table:
// "0*    10.42.0.10  9092" (the * marks the controller).
var brokerRow = regexp.MustCompile(`^\s*\d+\*?\s+\S+\s+\d+\s*$`)

// countClusterBrokers counts the brokers rpk cluster info lists.
func countClusterBrokers(lines []string) int {
	n, inBrokers := 0, false
	for _, l := range lines {
		switch t := strings.TrimSpace(l); {
		case t == "BROKERS":
			inBrokers = true
		case inBrokers && (t == "TOPICS" || t == "CLUSTER"):
			return n
		case inBrokers && brokerRow.MatchString(l):
			n++
		}
	}
	return n
}

// waitForBrokers polls rpk cluster info until it lists want brokers, with
// sleep between tries, for at most timeout in all. The deadline also cancels
// a call that is still running. It stops at once if the runner has no rpk:
// waiting cannot fix that.
func waitForBrokers(ctx context.Context, rpk RPKRunner, brokers string, want int, timeout time.Duration, sleep func(context.Context, time.Duration) error) error {
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	last := "no rpk cluster info call finished before the deadline"
	got, checks := 0, 0
	for {
		out, err := rpk.RunRPK(dctx, brokers, "cluster", "info")
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if dctx.Err() != nil {
			break // the deadline cut this call short: keep the last full answer
		}
		checks++
		if rpkMissing(out) {
			return fmt.Errorf("redpanda cluster check: rpk is not installed on the runner host: %s", strings.TrimSpace(strings.Join(out, "\n")))
		}
		got = countClusterBrokers(out)
		if err == nil && got >= want {
			return nil
		}
		last = strings.TrimSpace(strings.Join(out, "\n"))
		if err != nil {
			last = fmt.Sprintf("%v: %s", err, last)
		}
		if err := sleep(dctx, brokerHealthPoll); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
	}
	return fmt.Errorf("redpanda cluster not healthy after %s (%d checks): %d of %d brokers registered; last rpk cluster info: %s", timeout, checks, got, want, last)
}

// waitForRPK waits for the rpk binary on the runner host, with no deadline of
// its own: rpkScript already waits up to 10 minutes for it and then gives up.
// It runs before the broker clock starts, so a runner whose cloud-init is
// still installing rpk is neither charged to the brokers nor blamed on them.
func waitForRPK(ctx context.Context, rpk RPKRunner, brokers string) error {
	out, err := rpk.RunRPK(ctx, brokers, "version")
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if rpkMissing(out) {
		return fmt.Errorf("runner host check: rpk is not installed on the runner host: %s", strings.TrimSpace(strings.Join(out, "\n")))
	}
	if err != nil {
		return fmt.Errorf("runner host check: rpk version failed: %v: %s", err, strings.TrimSpace(strings.Join(out, "\n")))
	}
	return nil
}

// rpkMissing reports whether rpkScript gave up waiting for the rpk binary.
func rpkMissing(out []string) bool {
	for _, l := range out {
		if strings.HasPrefix(l, rpkMissingLine) {
			return true
		}
	}
	return false
}

// ConsoleOutputGetter reads an instance's serial console. EC2 keeps it for a
// while after the instance is terminated, but the runner reads it before
// teardown.
type ConsoleOutputGetter interface {
	ConsoleOutput(ctx context.Context, instanceID string) (string, error)
}

// ConsoleOutput returns the instance's latest console output, decoded.
func (a *awsEC2) ConsoleOutput(ctx context.Context, instanceID string) (string, error) {
	out, err := a.client.GetConsoleOutput(ctx, &ec2.GetConsoleOutputInput{InstanceId: aws.String(instanceID), Latest: aws.Bool(true)})
	if err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(aws.ToString(out.Output))
	if err != nil {
		return "", fmt.Errorf("decode console output: %w", err)
	}
	return string(raw), nil
}

// bootLogLines keeps the last bootLogTail cloud-init and systemd FAILED lines
// of a console log: the broker's boot script runs under cloud-init, so its
// output and the step that failed are in those lines.
func bootLogLines(console string) []string {
	var keep []string
	for l := range strings.SplitSeq(console, "\n") {
		l = strings.TrimRight(l, "\r")
		if strings.Contains(l, "cloud-init") || strings.Contains(l, "FAILED") {
			keep = append(keep, l)
		}
	}
	if len(keep) > bootLogTail {
		keep = keep[len(keep)-bootLogTail:]
	}
	return keep
}

// printBrokerBootLogs writes each broker's boot log tail to w, in node_id
// order, so a run whose cluster never formed shows why.
func printBrokerBootLogs(ctx context.Context, g ConsoleOutputGetter, ids []string, w io.Writer) {
	for i, id := range ids {
		console, err := g.ConsoleOutput(ctx, id)
		if err != nil {
			fmt.Fprintf(w, "--- broker %d (%s): console output unavailable: %v\n", i, id, err)
			continue
		}
		fmt.Fprintf(w, "--- broker %d (%s) boot log, last cloud-init lines:\n", i, id)
		for _, l := range bootLogLines(console) {
			fmt.Fprintln(w, l)
		}
	}
}

// splitList splits a comma-separated Terraform output, dropping empties.
func splitList(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// checkBrokers waits for the shared stack's Redpanda cluster before anything
// uses it. If it never forms, it prints each broker's boot log and returns
// the error, so the run's teardown still runs.
func checkBrokers(ctx context.Context, rpk RPKRunner, outs map[string]string, region string) error {
	brokers := outs["redpanda_broker_endpoints"]
	want := len(splitList(brokers))
	if want == 0 {
		return nil
	}
	// A runner without rpk is the runner's fault: fail without the broker
	// boot logs, which would point the reader at the brokers.
	if err := waitForRPK(ctx, rpk, brokers); err != nil {
		return err
	}
	err := waitForBrokers(ctx, rpk, brokers, want, brokerHealthTimeout, sleepCtx)
	if err == nil {
		fmt.Printf("redpanda cluster healthy: %d of %d brokers\n", want, want)
		return nil
	}
	fmt.Println("redpanda cluster never became healthy; broker boot logs follow")
	if c, cerr := NewEC2Client(ctx, region); cerr != nil {
		fmt.Printf("--- cannot read broker boot logs: %v\n", cerr)
	} else if g, ok := c.(ConsoleOutputGetter); ok {
		printBrokerBootLogs(ctx, g, splitList(outs["redpanda_broker_instance_ids"]), os.Stdout)
	}
	return err
}
