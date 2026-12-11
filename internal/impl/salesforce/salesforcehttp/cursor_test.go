// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package salesforcehttp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSnapshotOrg serves the endpoints the REST snapshot uses: the sObject
// catalogue, describe, and single-page queries. It records every SOQL query.
type fakeSnapshotOrg struct {
	sobjects     []string
	failDescribe map[string]bool

	mu      sync.Mutex
	queries []string
}

func (o *fakeSnapshotOrg) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const sobjectsPath = "/services/data/v65.0/sobjects"
	switch {
	case r.URL.Path == "/services/oauth2/token":
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "token"})
	case r.URL.Path == sobjectsPath:
		var list SObjectList
		for _, name := range o.sobjects {
			list.Sobjects = append(list.Sobjects, SObject{Name: name, Queryable: true})
		}
		_ = json.NewEncoder(w).Encode(list)
	case strings.HasSuffix(r.URL.Path, "/describe"):
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, sobjectsPath+"/"), "/describe")
		if o.failDescribe[name] {
			http.Error(w, "describe unavailable", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"fields": []map[string]string{{"name": "Id"}, {"name": name + "Field"}},
		})
	case r.URL.Path == "/services/data/v65.0/query":
		q := r.URL.Query().Get("q")
		o.mu.Lock()
		o.queries = append(o.queries, q)
		o.mu.Unlock()
		_ = json.NewEncoder(w).Encode(QueryResult{
			Done:    true,
			Records: []json.RawMessage{json.RawMessage(`{"Id":"1"}`)},
		})
	default:
		http.NotFound(w, r)
	}
}

func (o *fakeSnapshotOrg) client(t *testing.T) *Client {
	t.Helper()
	ts := httptest.NewServer(o)
	t.Cleanup(ts.Close)
	client, err := NewClient(ClientConfig{
		OrgURL:         ts.URL,
		ClientID:       "id",
		ClientSecret:   "secret",
		APIVersion:     "v65.0",
		QueryBatchSize: 2000,
		HTTPClient:     ts.Client(),
	})
	require.NoError(t, err)
	return client
}

// TestSnapshotCursorResumesByName checks that a snapshot cursor restored after
// a restart finds its place by sObject name. The sObject list is rebuilt on
// every start, so a cursor that only remembers list positions skips or repeats
// an sObject, and queries one with the fields of another, as soon as the list
// differs from the one the checkpoint was written against.
func TestSnapshotCursorResumesByName(t *testing.T) {
	t.Parallel()

	soql := func(names ...string) []string {
		out := make([]string, 0, len(names))
		for _, n := range names {
			out = append(out, "SELECT Id, "+n+"Field FROM "+n)
		}
		return out
	}

	for _, tc := range []struct {
		name string
		// The checkpoint is taken against before, after one fetch: Account is
		// read and Contact is assigned but not fetched yet.
		before []string
		// The restarted process sees after, minus the failed describes.
		after        []string
		failDescribe []string
		// legacy drops last_assigned from the checkpoint, as written by a
		// version that predates the field.
		legacy      bool
		wantQueries []string
	}{
		{
			name:        "unchanged list",
			before:      []string{"Account", "Contact", "Lead", "Opportunity"},
			after:       []string{"Account", "Contact", "Lead", "Opportunity"},
			wantQueries: soql("Contact", "Lead", "Opportunity"),
		},
		{
			name:         "describe of a finished sObject fails after restart",
			before:       []string{"Account", "Contact", "Lead", "Opportunity"},
			after:        []string{"Account", "Contact", "Lead", "Opportunity"},
			failDescribe: []string{"Account"},
			wantQueries:  soql("Contact", "Lead", "Opportunity"),
		},
		{
			name:         "checkpoint without last_assigned",
			before:       []string{"Account", "Contact", "Lead", "Opportunity"},
			after:        []string{"Account", "Contact", "Lead", "Opportunity"},
			failDescribe: []string{"Account"},
			legacy:       true,
			wantQueries:  soql("Contact", "Lead", "Opportunity"),
		},
		{
			name:        "sObject added ahead of the position",
			before:      []string{"Account", "Contact", "Lead"},
			after:       []string{"AIApplication", "Account", "Contact", "Lead"},
			wantQueries: soql("Contact", "Lead"),
		},
		{
			name:        "sObject added behind the position",
			before:      []string{"Account", "Contact", "Lead"},
			after:       []string{"Account", "Contact", "Individual", "Lead"},
			wantQueries: soql("Contact", "Individual", "Lead"),
		},
		{
			name:        "last assigned sObject is gone, snapshot restarts",
			before:      []string{"Account", "Contact", "Lead"},
			after:       []string{"Account", "Lead"},
			wantQueries: soql("Account", "Lead"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			first := &fakeSnapshotOrg{sobjects: tc.before}
			_, cursor, done, err := first.client(t).GetNextBatchParallel(t.Context(), Cursor{}, 1)
			require.NoError(t, err)
			require.False(t, done)
			require.Equal(t, soql("Account"), first.queries)
			require.Len(t, cursor.Slots, 1)
			require.Equal(t, "Contact", cursor.Slots[0].SObjectName)

			// Through the checkpoint and back, as a restart does.
			raw, err := json.Marshal(cursor)
			require.NoError(t, err)
			if tc.legacy {
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(raw, &fields))
				require.Contains(t, fields, "last_assigned")
				delete(fields, "last_assigned")
				raw, err = json.Marshal(fields)
				require.NoError(t, err)
			}
			var restored Cursor
			require.NoError(t, json.Unmarshal(raw, &restored))

			second := &fakeSnapshotOrg{sobjects: tc.after, failDescribe: map[string]bool{}}
			for _, name := range tc.failDescribe {
				second.failDescribe[name] = true
			}
			client := second.client(t)
			var gotSObjects []string
			for range len(tc.after) + 1 {
				batch, next, done, err := client.GetNextBatchParallel(t.Context(), restored, 1)
				require.NoError(t, err)
				for _, msg := range batch {
					name, _ := msg.MetaGet("sobject")
					gotSObjects = append(gotSObjects, name)
				}
				restored = next
				if done {
					break
				}
			}
			require.Empty(t, restored.Slots, "snapshot did not finish")

			assert.Equal(t, tc.wantQueries, second.queries)
			wantSObjects := make([]string, 0, len(tc.wantQueries))
			for _, q := range tc.wantQueries {
				wantSObjects = append(wantSObjects, q[strings.LastIndex(q, " ")+1:])
			}
			assert.Equal(t, wantSObjects, gotSObjects)
		})
	}
}

// TestSnapshotCursorRealignKeepsCallerSlots checks that relocating a cursor
// does not write through to the slots of the cursor the caller passed in: the
// caller persists that one as the checkpoint of the page being fetched.
func TestSnapshotCursorRealignKeepsCallerSlots(t *testing.T) {
	t.Parallel()

	org := &fakeSnapshotOrg{sobjects: []string{"Account", "Contact", "Lead"}, failDescribe: map[string]bool{"Account": true}}
	in := Cursor{
		Slots:        []ParallelSlot{{SObjectIndex: 1, SObjectName: "Contact"}},
		NextAssign:   2,
		LastAssigned: "Contact",
	}
	_, out, _, err := org.client(t).GetNextBatchParallel(t.Context(), in, 1)
	require.NoError(t, err)

	assert.Equal(t, []ParallelSlot{{SObjectIndex: 1, SObjectName: "Contact"}}, in.Slots)
	assert.Equal(t, Cursor{
		Slots:        []ParallelSlot{{SObjectIndex: 1, SObjectName: "Lead"}},
		NextAssign:   2,
		LastAssigned: "Lead",
	}, out)
}
