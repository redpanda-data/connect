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

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_FK16 shows that Get must return service.ErrKeyNotFound when
// retention (here DeleteRecords) removed each record of the partition: the
// high watermark is above 0 but no record is left to fetch.
func TestFV_Finding_FK16(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "fv_cache"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	c, err := NewRedpandaCache(opts, "fv_cache")
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(t.Context()) })

	require.NoError(t, c.Set(t.Context(), "k", []byte("v"), nil))
	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	defer cl.Close()
	_, err = kadm.NewClient(cl).DeleteRecords(t.Context(), kadm.Offsets{"fv_cache": {0: {Topic: "fv_cache", Partition: 0, At: 1}}})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = c.Get(ctx, "k")
	require.ErrorIs(t, err, service.ErrKeyNotFound)
}

// fk16Cache gives a redpanda cache on a fake cluster with one partition, and
// an admin client to trim that partition.
func fk16Cache(t *testing.T) (service.Cache, *kfake.Cluster, *kadm.Client) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "fv_cache"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	opts := []kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}
	c, err := NewRedpandaCache(opts, "fv_cache")
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	return c, cluster, kadm.NewClient(cl)
}

// TestRedpandaCacheGetAfterPartialTrim shows that Get still reads up to the
// last record when only the first records of the partition were removed.
func TestRedpandaCacheGetAfterPartialTrim(t *testing.T) {
	c, _, adm := fk16Cache(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	require.NoError(t, c.Set(ctx, "a", []byte("1"), nil))
	require.NoError(t, c.Set(ctx, "b", []byte("2"), nil))
	_, err := adm.DeleteRecords(ctx, kadm.Offsets{"fv_cache": {0: {Topic: "fv_cache", Partition: 0, At: 1}}})
	require.NoError(t, err)

	v, err := c.Get(ctx, "b")
	require.NoError(t, err)
	require.Equal(t, "2", string(v))
	_, err = c.Get(ctx, "a")
	require.ErrorIs(t, err, service.ErrKeyNotFound)
}

// TestRedpandaCacheLastOffsetTable pins the last offset that Get reads for a
// log start offset and a high watermark.
func TestRedpandaCacheLastOffsetTable(t *testing.T) {
	for _, tc := range []struct {
		start, end, last int64
		ok               bool
	}{
		{start: 0, end: 0, last: -1, ok: false},
		{start: 3, end: 3, last: -1, ok: false},
		{start: 0, end: 1, last: 0, ok: true},
		{start: 2, end: 5, last: 4, ok: true},
	} {
		last, ok := redpandaCacheLastOffset(tc.start, tc.end)
		require.Equal(t, tc.ok, ok, "start %d end %d", tc.start, tc.end)
		require.Equal(t, tc.last, last, "start %d end %d", tc.start, tc.end)
	}
}

// TestRedpandaCacheGetStartOffsetsError shows that Get returns the error of
// the request for the log start offsets.
func TestRedpandaCacheGetStartOffsetsError(t *testing.T) {
	c, cluster, _ := fk16Cache(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, c.Set(ctx, "k", []byte("v"), nil))

	// Refuse the first ListOffsets request for the earliest offset (timestamp
	// -2), which is the one of Get. The control function is dropped after
	// it, so the same request of the consumer would pass.
	cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.ListOffsetsRequest)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewListOffsetsResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				if rp.Timestamp != -2 {
					return nil, nil, false
				}
				sp := kmsg.NewListOffsetsResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.TopicAuthorizationFailed.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	_, err := c.Get(ctx, "k")
	require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
}
