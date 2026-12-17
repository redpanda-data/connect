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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gopkg.in/yaml.v3"

	"github.com/redpanda-data/connect/benchmarking/aws/plan"
)

const benchProjectTag = "redpanda-connect-bench"

var errTimeout = errors.New("timed out waiting for the shared bench stack")

// EC2API is the subset of *ec2.Client the lock wait uses.
type EC2API interface {
	DescribeInstances(context.Context, *ec2.DescribeInstancesInput, ...func(*ec2.Options)) (*ec2.DescribeInstancesOutput, error)
}

var _ EC2API = (*ec2.Client)(nil)

// dependencies are the external services, replaced in tests.
type dependencies struct {
	s3Objects func(ctx context.Context, bucket string) (plan.Objects, error)
	ec2       func(ctx context.Context) (EC2API, error)
	now       func() time.Time
}

var deps = dependencies{
	s3Objects: func(ctx context.Context, bucket string) (plan.Objects, error) {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("loading AWS config: %w", err)
		}
		return plan.NewS3Objects(s3.NewFromConfig(cfg), bucket), nil
	},
	ec2: func(ctx context.Context) (EC2API, error) {
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("loading AWS config: %w", err)
		}
		return ec2.NewFromConfig(cfg), nil
	},
	now: time.Now,
}

// openObjects resolves --store: s3://<bucket> or dir:<path>.
func openObjects(ctx context.Context, loc string) (plan.Objects, error) {
	switch {
	case strings.HasPrefix(loc, "s3://") && len(loc) > len("s3://") && !strings.Contains(loc[len("s3://"):], "/"):
		return deps.s3Objects(ctx, strings.TrimPrefix(loc, "s3://"))
	case strings.HasPrefix(loc, "dir:") && len(loc) > len("dir:"):
		return plan.NewDirObjects(strings.TrimPrefix(loc, "dir:")), nil
	default:
		return nil, fmt.Errorf("%w: --store %q: want s3://<bucket> or dir:<path>", errUsage, loc)
	}
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	return nil
}

func runBuild(args []string, stdout io.Writer) error {
	fs := newFlags("build")
	var (
		cfgPath, mode, channel, thread, store string
		msgSize                               int
		target                                float64
	)
	fs.StringVar(&cfgPath, "config", "", "pipeline config YAML")
	fs.IntVar(&msgSize, "message-size", 0, "message size in bytes")
	fs.Float64Var(&target, "target-mb-s", 0, "target throughput in MB/s")
	fs.StringVar(&mode, "mode", "", "cdc or bulk (default: derived from the input)")
	fs.StringVar(&channel, "slack-channel", "", "Slack channel of the requesting thread")
	fs.StringVar(&thread, "slack-thread", "", "Slack thread timestamp")
	fs.StringVar(&store, "store", "", "s3://<bucket> or dir:<path>")
	if err := parse(fs, args); err != nil {
		return err
	}
	switch {
	case cfgPath == "":
		return fmt.Errorf("%w: --config is required", errUsage)
	case msgSize <= 0:
		return fmt.Errorf("%w: --message-size must be positive", errUsage)
	case target <= 0:
		return fmt.Errorf("%w: --target-mb-s must be positive", errUsage)
	case mode != "" && mode != "cdc" && mode != "bulk":
		return fmt.Errorf("%w: --mode must be cdc or bulk", errUsage)
	case store == "":
		return fmt.Errorf("%w: --store is required", errUsage)
	}
	ctx := context.Background()
	objs, err := openObjects(ctx, store)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return fmt.Errorf("reading config: %w", err)
	}
	var cfg map[string]any
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fmt.Errorf("parsing config %s: %w", cfgPath, err)
	}
	p, err := plan.Build(cfg, plan.Workload{MessageSizeBytes: msgSize, TargetMBps: target, Mode: mode},
		plan.SlackRef{Channel: channel, ThreadTS: thread}, deps.now().UTC())
	if err != nil {
		return err
	}
	if err := plan.NewStore(objs).Put(ctx, p); err != nil {
		return err
	}
	return printPlan(stdout, p)
}

func runLock(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: lock <join|acquire|release|status> --store S [--holder H]", errUsage)
	}
	sub := args[0]
	fs := newFlags("lock " + sub)
	var (
		holder, store string
		ttl, wait     = plan.DefaultLockTTL, plan.DefaultLockTTL
		poll          = 2 * time.Minute
		lanes         = 1
	)
	fs.StringVar(&store, "store", "", "s3://<bucket> or dir:<path>")
	fs.IntVar(&lanes, "lanes", lanes, fmt.Sprintf("bench lanes, 1..%d", plan.MaxLanes))
	switch sub {
	case "acquire":
		fs.DurationVar(&ttl, "ttl", ttl, "lock lifetime")
		fs.DurationVar(&wait, "wait", wait, "how long to wait for the stack")
		fs.DurationVar(&poll, "poll", poll, "poll interval")
	case "join":
		// An early place in line, before the build and lint steps; acquire
		// refreshes it once it starts polling. Until then it only orders the
		// line: it never holds up a free lane, so a long ttl (covering a
		// cold build and lint) cannot block anyone.
		ttl = 90 * time.Minute
		fs.DurationVar(&ttl, "ttl", ttl, "how long the place is held without a refresh")
	case "release", "status":
	default:
		return fmt.Errorf("%w: unknown lock subcommand %q", errUsage, sub)
	}
	if sub != "status" {
		fs.StringVar(&holder, "holder", "", "lock holder id")
	}
	if err := parse(fs, args[1:]); err != nil {
		return err
	}
	switch {
	case sub != "status" && holder == "":
		return fmt.Errorf("%w: --holder is required", errUsage)
	case sub != "status" && !plan.ValidHolder(holder):
		return fmt.Errorf("%w: --holder must be letters, digits, '.', '_' or '-'", errUsage)
	case store == "":
		return fmt.Errorf("%w: --store is required", errUsage)
	case ttl <= 0 || wait < 0 || poll <= 0:
		return fmt.Errorf("%w: --ttl and --poll must be positive and --wait not negative", errUsage)
	case lanes < 1 || lanes > plan.MaxLanes:
		return fmt.Errorf("%w: --lanes must be 1..%d until runs have isolated stacks", errUsage, plan.MaxLanes)
	}
	ctx := context.Background()
	objs, err := openObjects(ctx, store)
	if err != nil {
		return err
	}
	q := plan.NewQueue(objs, lanes)
	switch sub {
	case "status":
		st, err := q.State(ctx)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(st)
	case "join":
		// An early place is optional (acquire joins again on every poll), so
		// a failure here only warns and never stops the run.
		if err := q.Join(ctx, holder, ttl, false); err != nil {
			fmt.Fprintf(stderr, "warning: could not take an early place in line for %s: %v\n", holder, err)
			return nil
		}
		pos, err := q.Position(ctx, holder)
		if err != nil {
			fmt.Fprintf(stderr, "warning: joined the line but could not read the place for %s: %v\n", holder, err)
			return nil
		}
		fmt.Fprintf(stderr, "%s is #%d in line for the bench\n", holder, pos)
		return nil
	case "release":
		if err := q.Release(ctx, holder); err != nil {
			if errors.Is(err, plan.ErrNoStore) {
				fmt.Fprintf(stderr, "warning: lock store %s does not exist; nothing to release for %s\n", store, holder)
				return nil
			}
			return err
		}
		fmt.Fprintf(stderr, "released lock and place in line for %s (no-op if it held neither)\n", holder)
		return nil
	}
	api, err := deps.ec2(ctx)
	if err != nil {
		return err
	}
	err = acquire(ctx, q, api, holder, ttl, wait, poll, stderr)
	if errors.Is(err, plan.ErrNoStore) {
		// Bot runs need the bucket too, so with no bucket there is no other
		// holder to collide with: the stack is ours once it is empty.
		fmt.Fprintf(stderr, "warning: lock store %s does not exist; treating the lock as acquired by %s\n", store, holder)
		return nil
	}
	return err
}

// acquire keeps holder's place in line and waits until it is holder's turn
// and no bench instance is running, then takes a lane. With one lane, "no
// instance running" means the previous run's teardown has finished; with
// isolated stacks (MaxLanes > 1) that check has to become per-session.
func acquire(ctx context.Context, q *plan.Queue, api EC2API, holder string, ttl, wait, poll time.Duration, log io.Writer) error {
	deadline := time.Now().Add(wait)
	ticketTTL := 2*poll + time.Minute // survives one missed poll
	noStore := false
	var lastErr error
	for {
		if !noStore {
			if err := q.Join(ctx, holder, ticketTTL, true); errors.Is(err, plan.ErrNoStore) {
				noStore = true
			} else if err != nil {
				// Acquire below reads the line again and fails on a lasting error.
				fmt.Fprintf(log, "error keeping a place in line (will retry): %v\n", err)
			}
		}
		n, err := runningBenchInstances(ctx, api)
		switch {
		case err != nil:
			// Retry on the next poll; fail only if it persists to the deadline.
			fmt.Fprintf(log, "error checking bench instances (will retry): %v\n", err)
			lastErr = err
		case noStore && n == 0:
			return plan.ErrNoStore
		case n == 0:
			lastErr = nil
			ok, err := q.Acquire(ctx, holder, ttl)
			switch {
			case err != nil:
				// Like an EC2 error: retry on the next poll, fail only if it
				// lasts to the deadline (which leaves the line first).
				fmt.Fprintf(log, "error reading the line (will retry): %v\n", err)
				lastErr = err
			case ok:
				fmt.Fprintf(log, "lock acquired by %s\n", holder)
				return nil
			default:
				logPlace(ctx, q, holder, log)
			}
		default:
			lastErr = nil
			fmt.Fprintf(log, "%d bench instance(s) still running; waiting\n", n)
			if !noStore {
				logPlace(ctx, q, holder, log)
			}
		}
		if !time.Now().Add(poll).Before(deadline) {
			if !noStore {
				if err := q.Leave(context.Background(), holder); err != nil {
					fmt.Fprintf(log, "warning: could not leave the line: %v\n", err)
				}
			}
			if lastErr != nil {
				return lastErr
			}
			return fmt.Errorf("%w: gave up after %s", errTimeout, wait)
		}
		select {
		case <-ctx.Done():
			_ = q.Leave(context.Background(), holder)
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// logPlace prints holder's place in line and who is on the bench.
func logPlace(ctx context.Context, q *plan.Queue, holder string, log io.Writer) {
	st, err := q.State(ctx)
	if err != nil {
		fmt.Fprintf(log, "waiting (could not read the line: %v)\n", err)
		return
	}
	pos := 0
	for _, w := range st.Waiting {
		if w.Holder == holder {
			pos = w.Position
		}
	}
	var on []string
	for _, ln := range st.Lanes {
		if ln.Holder != "" {
			on = append(on, fmt.Sprintf("%s until %s", ln.Holder, ln.ExpiresAt.Format(time.RFC3339)))
		}
	}
	busy := "no one (previous teardown finishing)"
	if len(on) > 0 {
		busy = strings.Join(on, ", ")
	}
	fmt.Fprintf(log, "#%d of %d in line; on the bench: %s\n", pos, len(st.Waiting), busy)
}

func runningBenchInstances(ctx context.Context, api EC2API) (int, error) {
	in := &ec2.DescribeInstancesInput{Filters: []ec2types.Filter{
		{Name: aws.String("tag:Project"), Values: []string{benchProjectTag}},
		{Name: aws.String("instance-state-name"), Values: []string{"pending", "running"}},
	}}
	n := 0
	for {
		out, err := api.DescribeInstances(ctx, in)
		if err != nil {
			return 0, fmt.Errorf("describing bench instances: %w", err)
		}
		for _, r := range out.Reservations {
			n += len(r.Instances)
		}
		if out.NextToken == nil {
			return n, nil
		}
		in.NextToken = out.NextToken
	}
}
