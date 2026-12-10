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

package doris

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_K281: a label in the metadata of the first message only must
// not cover the other messages of the batch. If that label is of a FINISHED
// job, Doris answers "Label Already Exists" and the batch is acked unloaded.
func TestFV_Finding_K281(t *testing.T) {
	out := &dorisStreamLoadOutput{conf: dorisStreamLoadConfig{LabelPrefix: "p"}}
	first := service.NewMessage([]byte(`{"id":1}`))
	first.MetaSetMut(dsMetaLabel, "p_finished_job")
	batch := service.MessageBatch{first, service.NewMessage([]byte(`{"id":2}`))}

	label := out.getOrCreateLabel(batch)
	assert.NotEqual(t, "p_finished_job", label)
	for i, msg := range batch {
		got, _ := msg.MetaGet(dsMetaLabel)
		assert.Equal(t, label, got, "message %d", i)
	}
}

// TestDorisLabelTwoDifferentLabels: a batch whose messages carry two
// different labels gets a new label, and each message carries it.
func TestDorisLabelTwoDifferentLabels(t *testing.T) {
	out := &dorisStreamLoadOutput{conf: dorisStreamLoadConfig{LabelPrefix: "p"}}
	first := service.NewMessage([]byte(`{"id":1}`))
	first.MetaSetMut(dsMetaLabel, "p_a")
	second := service.NewMessage([]byte(`{"id":2}`))
	second.MetaSetMut(dsMetaLabel, "p_b")
	batch := service.MessageBatch{first, second}

	label := out.getOrCreateLabel(batch)
	assert.NotEqual(t, "p_a", label)
	assert.NotEqual(t, "p_b", label)
	for i, msg := range batch {
		got, _ := msg.MetaGet(dsMetaLabel)
		assert.Equal(t, label, got, "message %d", i)
	}
}

// TestDorisWriteBatchMixedLabelIsLoaded: Doris has a FINISHED job of the
// label of the first message. A batch whose second message has no label is
// sent with a new label, so it is loaded and not acked by the "Label Already
// Exists" answer.
func TestDorisWriteBatchMixedLabelIsLoaded(t *testing.T) {
	const finished = "p_finished_job"
	var (
		mu     sync.Mutex
		labels []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		label := r.Header.Get(dsHeaderLabel)
		mu.Lock()
		labels = append(labels, label)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if label == finished {
			_, _ = w.Write([]byte(`{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED","Message":"exists"}`))
			return
		}
		_, _ = w.Write([]byte(`{"Status":"Success","Message":"OK","NumberLoadedRows":2}`))
	}))
	defer srv.Close()

	out, err := newDorisStreamLoadOutput(dorisStreamLoadConfig{
		URL:             srv.URL,
		Database:        "db",
		Table:           "tbl",
		Username:        "user",
		Password:        "pass",
		Format:          "json",
		ReadJSONByLine:  true,
		LabelPrefix:     "p",
		Timeout:         5 * time.Second,
		ColumnSeparator: dsDefaultColumnSep,
		LineDelimiter:   dsDefaultLineDelimiter,
	}, service.MockResources())
	require.NoError(t, err)

	first := service.NewMessage([]byte(`{"id":1}`))
	first.MetaSetMut(dsMetaLabel, finished)
	batch := service.MessageBatch{first, service.NewMessage([]byte(`{"id":2}`))}
	require.NoError(t, out.WriteBatch(t.Context(), batch))

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, labels, 1)
	assert.NotEmpty(t, labels[0])
	assert.NotEqual(t, finished, labels[0])
}
