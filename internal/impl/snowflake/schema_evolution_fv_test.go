// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package snowflake

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/snowflake/streaming"
)

// fvSchemaEvolver returns a schema evolver whose REST client talks to a fake
// SQL API. statements gets the statement of each RunSQL call.
func fvSchemaEvolver(t *testing.T) (evolver *snowpipeSchemaEvolver, statements func() []string) {
	t.Helper()
	var (
		mu   sync.Mutex
		seen []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req streaming.RunSQLRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		seen = append(seen, req.Statement)
		mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	logger := service.MockResources().Logger()
	client, err := streaming.NewRestClient(streaming.RestOptions{
		Account: "account", User: "user", URL: ts.URL, PrivateKey: key, Logger: logger,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return &snowpipeSchemaEvolver{logger: logger, restClient: client, db: "db", schema: "schema", table: "table"},
		func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), seen...)
		}
}

// TestCreateOutputTableQuotedKey: the CREATE TABLE of schema evolution names
// the column that a quoted key maps to.
func TestCreateOutputTableQuotedKey(t *testing.T) {
	evolver, statements := fvSchemaEvolver(t)
	msg := service.NewMessage(nil)
	msg.SetStructured(map[string]any{`"Foo"`: 1})
	require.NoError(t, evolver.CreateOutputTable(t.Context(), service.MessageBatch{msg}))
	got := statements()
	require.Len(t, got, 1)
	assert.Contains(t, got[0], `IDENTIFIER(?) ("Foo" DOUBLE)`)
}

// TestMigrateMissingColumnQuotedKey: the ALTER TABLE of schema evolution
// adds the column that a quoted key maps to.
func TestMigrateMissingColumnQuotedKey(t *testing.T) {
	evolver, statements := fvSchemaEvolver(t)
	msg := service.NewMessage(nil)
	msg.SetStructured(map[string]any{`"Foo"`: 1})
	require.NoError(t, evolver.MigrateMissingColumn(t.Context(), streaming.NewMissingColumnError(msg, `"Foo"`, 1)))
	got := statements()
	require.Len(t, got, 1)
	assert.Contains(t, got[0], `ADD COLUMN IF NOT EXISTS "Foo" DOUBLE`)
}

// TestMigrateNotNullColumnQuotesName: the ALTER TABLE of schema evolution
// that drops a NOT NULL constraint quotes the column name, so a name that is
// not a plain identifier still names its column.
func TestMigrateNotNullColumnQuotesName(t *testing.T) {
	for reported, want := range map[string]string{
		`FOO`:      `"FOO"`,
		`"foo"`:    `"foo"`,
		`MY\ COL`:  `"MY COL"`,
		`"my col"`: `"my col"`,
		`ORDER`:    `"ORDER"`,
	} {
		t.Run(reported, func(t *testing.T) {
			evolver, statements := fvSchemaEvolver(t)
			msg := service.NewMessage(nil)
			require.NoError(t, evolver.MigrateNotNullColumn(t.Context(), streaming.NewNonNullColumnError(msg, reported)))
			got := statements()
			require.Len(t, got, 1)
			assert.Contains(t, got[0], want+" DROP NOT NULL,")
			assert.Contains(t, got[0], want+" COMMENT 'column altered")
		})
	}
}
