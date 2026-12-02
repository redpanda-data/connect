// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledbtest

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"os"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/xstream"
)

// ClientLibraryEnv names the environment variable that holds the path of the
// Oracle client library (libclntsh) for the XStream tests. Set it when the
// library is not on the library search path. On macOS, prefer it over
// DYLD_LIBRARY_PATH, which the system removes from the environment of many
// commands.
const ClientLibraryEnv = "RPCN_TEST_ORACLE_CLIENT_LIBRARY"

// StreamMode is one of the ways the oracledb_cdc input reads changes.
type StreamMode struct {
	// Name is "logminer" or "xstream".
	Name string
}

// IsXStream reports whether the mode reads changes from XStream.
func (m StreamMode) IsXStream() bool { return m.Name == "xstream" }

// ForEachStreamMode runs test as a subtest once for LogMiner and once for
// XStream, so that a test that does not depend on how changes are read covers
// both. The XStream subtest is skipped where the Oracle client library is not
// installed.
func ForEachStreamMode(t *testing.T, test func(t *testing.T, mode StreamMode)) {
	t.Helper()
	for _, mode := range []StreamMode{{Name: "logminer"}, {Name: "xstream"}} {
		t.Run(mode.Name, func(t *testing.T) {
			if mode.IsXStream() {
				if err := xstream.Available(os.Getenv(ClientLibraryEnv)); err != nil {
					t.Skipf("skipping XStream (set %s to the path of libclntsh if it is not on the library search path): %v", ClientLibraryEnv, err)
				}
				// Each XStream pipeline starts a capture process in the shared
				// container, which is slow to start when several start at
				// once. So the XStream subtests run one at a time.
				xstreamSlot <- struct{}{}
				t.Cleanup(func() { <-xstreamSlot })
			}
			test(t, mode)
		})
	}
}

// xstreamSlot is held by the XStream subtest that is running.
var xstreamSlot = make(chan struct{}, 1)

// outboundServerSeq makes the outbound server names of one test unique.
var outboundServerSeq atomic.Uint32

// Config returns the block of the oracledb_cdc config that selects the mode,
// indented by two spaces like the other fields of the input.
//
// For LogMiner it is logminerBlock, the `logminer:` block of the test. For
// XStream it is an `xstream:` block that tells the input to create an outbound
// server with a name that is unique to the call. The server is dropped when
// the test ends.
func (m StreamMode) Config(t *testing.T, logminerBlock string, opts ...ConfigOption) string {
	t.Helper()
	if !m.IsXStream() {
		return logminerBlock
	}
	var o configOptions
	for _, opt := range opts {
		opt(&o)
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(t.Name()))
	server := fmt.Sprintf("RPCN_%08X_%d", h.Sum32(), outboundServerSeq.Add(1))
	t.Cleanup(func() { dropOutboundServer(t, server) })
	block := `
  xstream:
    outbound_server_name: ` + server + `
    create_outbound_server: true`
	if lib := os.Getenv(ClientLibraryEnv); lib != "" {
		block += "\n    client_library_path: " + lib
	}
	// lob_enabled means the same in both blocks, so carry it over. %t is for
	// a config that the test formats.
	if m := lobEnabledSetting.FindString(logminerBlock); m != "" {
		block += "\n    " + m
	}
	// A checkpoint can only be resumed on the outbound server that it was
	// taken with (see xstream.Reader.CheckResumable), and each call creates
	// its own server. So each call also gets its own checkpoint, where
	// LogMiner pipelines of one test can share one.
	if !o.keepCheckpointKey {
		block += "\n  checkpoint_cache_key: " + server
	}
	return block
}

var lobEnabledSetting = regexp.MustCompile(`lob_enabled: *(true|false|%t)`)

type configOptions struct {
	keepCheckpointKey bool
}

// ConfigOption changes what StreamMode.Config returns.
type ConfigOption func(*configOptions)

// KeepCheckpointKey is for a config that sets checkpoint_cache_key itself:
// StreamMode.Config then does not set it.
func KeepCheckpointKey() ConfigOption {
	return func(o *configOptions) { o.keepCheckpointKey = true }
}

// dropOutboundServer drops an outbound server from the shared container. The
// input creates the server in the container it connects to, which is either
// CDB$ROOT or the PDB, so both are tried.
func dropOutboundServer(t *testing.T, server string) {
	ctx := context.Background()
	for _, db := range []*sql.DB{shared.cfg.dbConn, shared.cfg.pdbConn} {
		if db == nil {
			continue
		}
		var count int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_XSTREAM_OUTBOUND WHERE SERVER_NAME = :1`, server).Scan(&count); err != nil || count == 0 {
			continue
		}
		// The database refuses the drop until the client has detached.
		var dropErr error
		for range 10 {
			if _, dropErr = db.ExecContext(ctx, `BEGIN DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => :1); END;`, server); dropErr == nil {
				break
			}
			time.Sleep(time.Second)
		}
		if dropErr != nil {
			t.Logf("dropping XStream outbound server %s: %v", server, dropErr)
		}
	}
}
