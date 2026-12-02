// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// postCreateSettle is how long EnsureOutboundServer waits after it creates an
// outbound server, before a snapshot can use flashback queries.
const postCreateSettle = 6 * time.Second

// oraProcessExists is the error of DBMS_XSTREAM_ADM.CREATE_OUTBOUND for a
// server name that is in use.
const oraProcessExists = "ORA-26668"

// EnsureOutboundServer checks that the configured outbound server exists. If
// it does not, and create_outbound_server is set, it creates the server for
// the monitored tables.
//
// Call it before the snapshot SCN or the streaming start SCN is read: the
// capture process of a new outbound server only sees changes made after its
// creation.
func (r *Reader) EnsureOutboundServer(ctx context.Context) error {
	name := r.cfg.ServerName()
	exists, err := outboundServerExists(ctx, r.db, name)
	if err != nil {
		return err
	}
	if exists {
		r.log.Infof("Using existing XStream outbound server %s", name)
		return nil
	}
	if !r.cfg.CreateOutboundServer {
		return fmt.Errorf("XStream outbound server %s does not exist: create it with DBMS_XSTREAM_ADM.CREATE_OUTBOUND, or set create_outbound_server to let the connector create it", name)
	}
	r.log.Infof("Creating XStream outbound server %s for %d table(s)", name, len(r.tables))
	if _, err := r.db.ExecContext(ctx, createOutboundSQL(name, r.cfg.PDBName, r.tables)); err != nil {
		// ALL_XSTREAM_OUTBOUND does not list a server that the database
		// disabled, so the lookup above can miss one that exists.
		if strings.Contains(err.Error(), oraProcessExists) {
			r.log.Infof("Using existing XStream outbound server %s", name)
			return nil
		}
		return fmt.Errorf("creating XStream outbound server %s (the user needs the XSTREAM_CAPTURE role, and the database needs enable_goldengate_replication=TRUE and ARCHIVELOG mode): %w", name, err)
	}
	// The username of each change is an optional attribute that the capture
	// process only includes on request.
	if _, err := r.db.ExecContext(ctx, includeUsernameSQL(name)); err != nil {
		r.log.Warnf("Unable to include the username attribute in XStream outbound server %s, so change events have no username metadata: %v", name, err)
	}
	// Creating the server prepares each table for capture, which counts as a
	// change of the table definition. A flashback query (AS OF SCN), as the
	// snapshot runs, fails with ORA-01466 for an SCN that the database cannot
	// yet tell apart from that change, and it maps SCNs to times in steps of
	// 3 seconds. Wait out that window once, here, so the snapshot SCN is
	// clear of it.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(postCreateSettle):
	}
	return nil
}

func outboundServerExists(ctx context.Context, db *sql.DB, name string) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_XSTREAM_OUTBOUND WHERE SERVER_NAME = :1`, name).Scan(&count); err != nil {
		return false, fmt.Errorf("looking up XStream outbound server %s: %w", name, err)
	}
	return count > 0, nil
}

// createOutboundSQL returns the PL/SQL block that creates an outbound server
// that captures tables. With a pdbName, the server is created in the CDB root
// and captures from that pluggable database.
func createOutboundSQL(name, pdbName string, tables []replication.UserTable) string {
	var b strings.Builder
	b.WriteString("DECLARE\n  tables DBMS_UTILITY.UNCL_ARRAY;\n  schemas DBMS_UTILITY.UNCL_ARRAY;\nBEGIN\n")
	for i, t := range tables {
		fmt.Fprintf(&b, "  tables(%d) := %s;\n", i+1, sqlLiteral(qualifiedName(t)))
	}
	// The arrays end at their first NULL entry.
	fmt.Fprintf(&b, "  tables(%d) := NULL;\n  schemas(1) := NULL;\n", len(tables)+1)
	b.WriteString("  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(\n    server_name => " + sqlLiteral(name) + ",\n")
	if pdbName != "" {
		b.WriteString("    source_container_name => " + sqlLiteral(strings.ToUpper(pdbName)) + ",\n")
	}
	b.WriteString("    table_names => tables,\n    schema_names => schemas);\nEND;")
	return b.String()
}

// qualifiedName returns the quoted SCHEMA.TABLE name of t, as
// DBMS_XSTREAM_ADM takes it.
func qualifiedName(t replication.UserTable) string {
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	return quote(t.Schema) + "." + quote(t.Name)
}

func sqlLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// startOutboundServer starts an outbound server that the database disabled.
func startOutboundServer(ctx context.Context, db *sql.DB, name string) error {
	if _, err := db.ExecContext(ctx, "BEGIN DBMS_XSTREAM_ADM.START_OUTBOUND(server_name => "+sqlLiteral(name)+"); END;"); err != nil {
		return fmt.Errorf("starting XStream outbound server %s: %w", name, err)
	}
	return nil
}

// includeUsernameSQL returns the PL/SQL block that makes the capture process
// of an outbound server include the username of each change.
func includeUsernameSQL(name string) string {
	return `DECLARE
  capture VARCHAR2(128);
BEGIN
  SELECT CAPTURE_NAME INTO capture FROM ALL_XSTREAM_OUTBOUND WHERE SERVER_NAME = ` + sqlLiteral(name) + `;
  DBMS_CAPTURE_ADM.INCLUDE_EXTRA_ATTRIBUTE(capture_name => capture, attribute_name => 'username', include => TRUE);
END;`
}

// CheckResumable reports whether the outbound server can provide every change
// after scn, the checkpoint that streaming resumes from.
//
// A capture process only sees changes from its start SCN on, which is when its
// outbound server was created. Resuming from an older checkpoint (one taken
// with LogMiner, or before the server was dropped and created again) would
// skip the changes in between without an error.
func (r *Reader) CheckResumable(ctx context.Context, scn replication.SCN) error {
	name := r.cfg.ServerName()
	var startSCN uint64
	err := r.db.QueryRowContext(ctx, `SELECT c.START_SCN FROM ALL_XSTREAM_OUTBOUND o JOIN ALL_CAPTURE c ON c.CAPTURE_NAME = o.CAPTURE_NAME WHERE o.SERVER_NAME = :1`, name).Scan(&startSCN)
	if errors.Is(err, sql.ErrNoRows) {
		// The capture process is not visible to this user, so there is
		// nothing to compare with.
		r.log.Debugf("Unable to read the start SCN of XStream outbound server %s, so the checkpoint is not validated against it", name)
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading the start SCN of XStream outbound server %s: %w", name, err)
	}
	if uint64(scn) < startSCN {
		return fmt.Errorf("checkpoint SCN %d is older than SCN %d, where XStream outbound server %s starts: the changes in between cannot be read from it. To capture the current state of the tables, clear the checkpoint cache and set snapshot_mode to snapshot_and_stream", scn, startSCN, name)
	}
	return nil
}
