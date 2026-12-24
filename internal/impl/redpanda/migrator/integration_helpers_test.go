// Copyright 2025 Redpanda Data, Inc.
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

package migrator_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	mobynet "github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/redpanda-data/benthos/v4/public/service/integration"
	"github.com/redpanda-data/connect/v4/internal/impl/redpanda/migrator"
	"github.com/redpanda-data/connect/v4/internal/impl/redpanda/redpandatest"
)

const migratorTestTopic = "test_topic"

// EmbeddedRedpandaCluster represents a Redpanda cluster with client and admin access.
type EmbeddedRedpandaCluster struct {
	redpandatest.Endpoints
	Client *kgo.Client
	Admin  *kadm.Client
	t      *testing.T
}

type redpandatestConfigOptKind int8

const (
	redpandatestConfigOptKindSrc redpandatestConfigOptKind = iota
	redpandatestConfigOptKindDst
)

type redpandatestConfigOpt func(redpandatestConfigOptKind, *redpandatest.Config)

// containerPairSlots limits how many tests hold a source and destination
// pair of Redpanda containers at the same time. The tests in this package run
// in parallel, and without a limit go test starts up to GOMAXPROCS pairs. On
// a CI runner with 32 CPUs that is 64 containers. Each container reserves
// about 2000 Linux AIO events (with redpandatest.WithLowAIOUsage) from a host
// limit of 65536, and asks Redpanda for 1 GiB of memory.
var containerPairSlots = make(chan struct{}, 8)

// startRedpandaSourceAndDestination starts two containers for Redpanda and
// returns the EmbeddedRedpandaCluster for each container.
//
// It blocks until a slot in containerPairSlots is free, and frees the slot
// when the test ends. A test must not call it again while it holds a slot,
// for example from a parallel subtest, or the package can deadlock.
func startRedpandaSourceAndDestination(t *testing.T, opts ...redpandatestConfigOpt) (src, dst EmbeddedRedpandaCluster) {
	var err error

	// Registered before the container cleanups, so it runs after them.
	containerPairSlots <- struct{}{}
	t.Cleanup(func() { <-containerPairSlots })

	src = EmbeddedRedpandaCluster{t: t}
	dst = EmbeddedRedpandaCluster{t: t}

	srcCfg := redpandatest.Config{
		AutoCreateTopics: false,
	}
	for _, opt := range opts {
		opt(redpandatestConfigOptKindSrc, &srcCfg)
	}

	dstCfg := redpandatest.Config{
		AutoCreateTopics: false,
	}
	for _, opt := range opts {
		opt(redpandatestConfigOptKindDst, &dstCfg)
	}

	src.Endpoints, _, err = redpandatest.StartSingleBrokerWithConfig(t, srcCfg)
	require.NoError(t, err)

	dst.Endpoints, _, err = redpandatest.StartSingleBrokerWithConfig(t, dstCfg)
	require.NoError(t, err)

	src.Client, err = kgo.NewClient(
		kgo.SeedBrokers(src.BrokerAddr),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	t.Cleanup(func() { src.Client.Close() })

	dst.Client, err = kgo.NewClient(
		kgo.SeedBrokers(dst.BrokerAddr),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ConsumeTopics(migratorTestTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { dst.Client.Close() })

	src.Admin = kadm.NewClient(src.Client)

	// The destination admin uses its own client, not dst.Client. dst.Client
	// consumes migratorTestTopic before the topic exists, so its metadata
	// cache keeps UNKNOWN_TOPIC_OR_PARTITION for the topic. franz-go v1.22.2
	// does not drop that entry when the client creates the topic, and
	// kadm.Client.ListTopics reads the cache. A topic lookup on dst.Client
	// right after the create then fails.
	dstAdminClient, err := kgo.NewClient(kgo.SeedBrokers(dst.BrokerAddr))
	require.NoError(t, err)
	t.Cleanup(func() { dstAdminClient.Close() })
	dst.Admin = kadm.NewClient(dstAdminClient)

	src.CreateTopic(migratorTestTopic)

	return src, dst
}

const (
	redpandaTestOpTimeout   = time.Second
	redpandaTestWaitTimeout = 10 * time.Second
)

// CreateTopic creates a topic if it doesn't exist
func (e *EmbeddedRedpandaCluster) CreateTopic(topic string) {
	e.t.Helper()
	e.CreateTopicWithConfigs(topic, nil)
}

func (e *EmbeddedRedpandaCluster) CreateTopicWithConfigs(topic string, configs map[string]*string) {
	e.t.Helper()

	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestOpTimeout)
	defer cancel()

	_, err := e.Admin.CreateTopic(ctx, 2, 1, configs, topic)
	if err != nil {
		e.t.Errorf("Failed to create topic %s: %v", topic, err)
	}
}

// CreateACLAllow creates an ALLOW ACL for a principal and operation on a topic.
func (e *EmbeddedRedpandaCluster) CreateACLAllow(topic, principal string, op kmsg.ACLOperation) {
	e.t.Helper()

	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestOpTimeout)
	defer cancel()

	b := kadm.NewACLs().
		Topics(topic).
		ResourcePatternType(kadm.ACLPatternLiteral).
		Operations(op).
		Allow(principal)
	_, err := e.Admin.CreateACLs(ctx, b)
	require.NoError(e.t, err)
}

// CreateClusterACLAllow creates an ALLOW ACL for a principal and operation on the cluster resource.
func (e *EmbeddedRedpandaCluster) CreateClusterACLAllow(principal string, op kmsg.ACLOperation) {
	e.t.Helper()

	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestOpTimeout)
	defer cancel()

	b := kadm.NewACLs().
		Clusters().
		ResourcePatternType(kadm.ACLPatternLiteral).
		Operations(op).
		Allow(principal)
	_, err := e.Admin.CreateACLs(ctx, b)
	require.NoError(e.t, err)
}

// DescribeTopicACLs returns ACLs for a topic.
func (e *EmbeddedRedpandaCluster) DescribeTopicACLs(topic string) ([]kadm.DescribedACL, error) {
	e.t.Helper()

	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestOpTimeout)
	defer cancel()

	return migrator.DescribeACLs(ctx, e.Admin, topic)
}

// TopicConfig returns the value of the configuration entry with key `key` for
// topic `topic`, or nil if the key is not found.
func (e *EmbeddedRedpandaCluster) TopicConfig(topic, key string) *string {
	e.t.Helper()
	_, rc, err := migrator.TopicDetailsWithClient(e.t.Context(), e.Admin, topic)
	if err != nil {
		e.t.Errorf("Failed to get topic configs for topic %s: %v", topic, err)
	}
	for _, cfg := range rc.Configs {
		if cfg.Key == key {
			return cfg.Value
		}
	}
	return nil
}

// Produce sends a message with the given value to the specified topic
func (e *EmbeddedRedpandaCluster) Produce(topic string, value []byte, opts ...func(*kgo.Record)) {
	e.t.Helper()

	// A produce to a newly created topic waits for the client's next
	// metadata update. dst.Client consumes migratorTestTopic, which many
	// tests never create on the destination, so each of its updates has an
	// inner error. Since franz-go v1.22.5 the wait before the next update
	// then backs off up to MetadataMinAge, which is longer than
	// redpandaTestOpTimeout.
	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestWaitTimeout)
	defer cancel()

	record := &kgo.Record{
		Topic: topic,
		Key:   value,
		Value: value,
	}
	for _, opt := range opts {
		opt(record)
	}
	require.NoError(e.t, e.Client.ProduceSync(ctx, record).FirstErr())
}

func ProduceToTopicOpt(topic string) func(*kgo.Record) {
	return func(r *kgo.Record) {
		r.Topic = topic
	}
}

func ProduceToPartitionOpt(partition int) func(*kgo.Record) {
	return func(r *kgo.Record) {
		r.Partition = int32(partition)
	}
}

func ProduceWithSchemaIDOpt(schemaID int) func(*kgo.Record) {
	return func(r *kgo.Record) {
		hdr := make([]byte, 5)
		hdr[0] = 0
		binary.BigEndian.PutUint32(hdr[1:], uint32(schemaID))
		r.Value = append(hdr, r.Value...)
	}
}

func (e *EmbeddedRedpandaCluster) CommitOffset(group, topic string, part, at int) {
	e.t.Helper()

	ctx, cancel := context.WithTimeout(e.t.Context(), redpandaTestOpTimeout)
	defer cancel()

	var offs kadm.Offsets
	offs.Add(kadm.Offset{
		Topic:     topic,
		Partition: int32(part),
		At:        int64(at),
	})
	_, err := e.Admin.CommitOffsets(ctx, group, offs)
	require.NoError(e.t, err)
}

// writeToTopic produces num messages to a topic.
func writeToTopic(cluster EmbeddedRedpandaCluster, numMessages int, opts ...func(*kgo.Record)) {
	for i := range numMessages {
		cluster.Produce(migratorTestTopic, []byte(strconv.Itoa(i)), opts...)
	}
	cluster.t.Logf("Successfully wrote %d messages to topic %s", numMessages, migratorTestTopic)
}

// readTopicContent reads specified number of messages from a topic.
func readTopicContent(cluster EmbeddedRedpandaCluster, numMessages int) []*kgo.Record {
	return readTopicContentContext(cluster.t.Context(), cluster, numMessages)
}

// readTopicContentContext reads specified number of messages from a topic.
func readTopicContentContext(ctx context.Context, cluster EmbeddedRedpandaCluster, numMessages int) []*kgo.Record {
	t := cluster.t
	client := cluster.Client
	records := make([]*kgo.Record, 0, numMessages)
	for len(records) < numMessages {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			require.NoError(t, errs[0].Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})

		select {
		case <-ctx.Done():
			require.Fail(t, "Timed out waiting for messages")
			return nil
		default:
			if len(records) < numMessages {
				t.Logf("Waiting for more messages... %d/%d", len(records), numMessages)
				time.Sleep(100 * time.Millisecond)
			}
		}
	}

	return records
}

func consume(cluster EmbeddedRedpandaCluster, topic, group string, numMessages int, opts ...kgo.Opt) []kgo.Record {
	ctx := cluster.t.Context()
	t := cluster.t

	clientOpts := []kgo.Opt{
		kgo.SeedBrokers(cluster.BrokerAddr),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
	}
	clientOpts = append(clientOpts, opts...)

	client, err := kgo.NewClient(clientOpts...)
	require.NoError(t, err)
	defer client.Close()

	records := make([]kgo.Record, 0, numMessages)
	for len(records) < numMessages {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			require.NoError(t, errs[0].Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, *r)
		})

		if len(records) < numMessages {
			select {
			case <-ctx.Done():
				require.Fail(t, "timed out consuming messages")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	require.NoError(t, client.CommitUncommittedOffsets(ctx))

	return records
}

// ListTopics lists all topics.
func (e *EmbeddedRedpandaCluster) ListTopics() []string {
	metadata, err := e.Admin.Metadata(kadm.WithAuthorizedOps(e.t.Context()))
	require.NoError(e.t, err)

	topics := make([]string, 0, len(metadata.Topics))
	for name := range metadata.Topics {
		if strings.HasPrefix(name, "_") {
			continue
		}
		topics = append(topics, name)
	}

	return topics
}

// DescribeTopic describes a topic with partition details.
func (e *EmbeddedRedpandaCluster) DescribeTopic(topic string) kadm.TopicDetail {
	details, err := e.Admin.ListTopics(e.t.Context(), topic)
	require.NoError(e.t, err)
	require.Contains(e.t, details, topic)
	return details[topic]
}

// ListGroups lists all consumer groups and logs the output.
func (e *EmbeddedRedpandaCluster) ListGroups() []string {
	groups, err := e.Admin.ListGroups(e.t.Context())
	require.NoError(e.t, err)

	groupNames := make([]string, 0, len(groups))
	for _, g := range groups {
		groupNames = append(groupNames, g.Group)
	}
	return groupNames
}

// DescribeGroup describes a consumer group.
func (e *EmbeddedRedpandaCluster) DescribeGroup(group string) kadm.DescribedGroup {
	groups, err := e.Admin.DescribeGroups(e.t.Context(), group)
	require.NoError(e.t, err)
	require.Len(e.t, groups, 1)

	return groups[group]
}

type EmbeddedConfluentCluster struct {
	EmbeddedRedpandaCluster
	ConnectURL string
}

// startConfluent starts a Confluent CP cluster using testcontainers. Adapted from
// https://github.com/confluentinc/cp-all-in-one/.
func startConfluent(t *testing.T, connect bool) EmbeddedConfluentCluster {
	t.Helper()

	ctx := t.Context()

	// Create a shared Docker network so containers can address each other by hostname.
	rpNet, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := rpNet.Remove(context.Background()); err != nil {
			t.Logf("failed to remove docker network: %v", err)
		}
	})

	// Get free ports for Kafka and Schema Registry external listeners.
	kafkaPort, err := integration.GetFreePort()
	require.NoError(t, err)
	schemaRegistryPort, err := integration.GetFreePort()
	require.NoError(t, err)

	// Start Kafka container (Confluent CP Server) with alias "broker" on the shared network.
	kafkaContainer, err := testcontainers.Run(ctx, "confluentinc/cp-server:8.0.0",
		network.WithNetwork([]string{"broker"}, rpNet),
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = mobynet.PortMap{
				mobynet.MustParsePort("9092/tcp"): []mobynet.PortBinding{{HostIP: netip.MustParseAddr("0.0.0.0"), HostPort: strconv.Itoa(kafkaPort)}},
			}
		}),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                     "1",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":              "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT",
			"KAFKA_ADVERTISED_LISTENERS":                        fmt.Sprintf("PLAINTEXT://broker:29092,PLAINTEXT_HOST://localhost:%d", kafkaPort),
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":            "0",
			"KAFKA_CONFLUENT_LICENSE_TOPIC_REPLICATION_FACTOR":  "1",
			"KAFKA_CONFLUENT_BALANCER_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":               "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR":    "1",
			"KAFKA_DEFAULT_REPLICATION_FACTOR":                  "1",
			"KAFKA_MIN_INSYNC_REPLICAS":                         "1",
			"KAFKA_PROCESS_ROLES":                               "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                    "1@broker:29093",
			"KAFKA_LISTENERS":                                   "PLAINTEXT://broker:29092,CONTROLLER://broker:29093,PLAINTEXT_HOST://0.0.0.0:9092",
			"KAFKA_INTER_BROKER_LISTENER_NAME":                  "PLAINTEXT",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                   "CONTROLLER",
			"KAFKA_LOG_DIRS":                                    "/tmp/kraft-combined-logs",
			"CLUSTER_ID":                                        "MkU3OEVBNTcwNTJENDM2Qk",
			"CONFLUENT_METRICS_ENABLE":                          "false",
			"CONFLUENT_SUPPORT_CUSTOMER_ID":                     "anonymous",
			// Prevent log cleanup during testing
			"KAFKA_LOG_RETENTION_MS":    "-1",
			"KAFKA_LOG_RETENTION_BYTES": "-1",
			"KAFKA_LOG_SEGMENT_BYTES":   "1073741824",
			"KAFKA_LOG_CLEANUP_POLICY":  "delete",
			"KAFKA_LOG_CLEANER_ENABLE":  "false",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForListeningPort("9092/tcp").WithStartupTimeout(2*time.Minute),
		),
	)
	testcontainers.CleanupContainer(t, kafkaContainer)
	require.NoError(t, err)

	// Wait for Kafka to be healthy
	brokerAddr := fmt.Sprintf("localhost:%d", kafkaPort)
	require.Eventually(t, func() bool {
		client, err := kgo.NewClient(
			kgo.SeedBrokers(brokerAddr),
			kgo.ClientID("health-check"),
		)
		if err != nil {
			return false
		}
		defer client.Close()

		ctx2, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return client.Ping(ctx2) == nil
	}, 2*time.Minute, time.Second)
	t.Log("Kafka container is healthy")

	// Start Schema Registry container with alias "schema-registry" on the shared network.
	schemaRegistryContainer, err := testcontainers.Run(ctx, "confluentinc/cp-schema-registry:8.0.0",
		network.WithNetwork([]string{"schema-registry"}, rpNet),
		testcontainers.WithExposedPorts("8081/tcp"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = mobynet.PortMap{
				mobynet.MustParsePort("8081/tcp"): []mobynet.PortBinding{{HostIP: netip.MustParseAddr("0.0.0.0"), HostPort: strconv.Itoa(schemaRegistryPort)}},
			}
		}),
		testcontainers.WithEnv(map[string]string{
			"SCHEMA_REGISTRY_HOST_NAME":                    "schema-registry",
			"SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS": "broker:29092",
			"SCHEMA_REGISTRY_LISTENERS":                    "http://0.0.0.0:8081",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForListeningPort("8081/tcp").WithStartupTimeout(2*time.Minute),
		),
	)
	testcontainers.CleanupContainer(t, schemaRegistryContainer)
	require.NoError(t, err)

	schemaRegistryURL := fmt.Sprintf("http://localhost:%d", schemaRegistryPort)

	// Wait for Schema Registry to be healthy
	require.Eventually(t, func() bool {
		ctx2, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx2, http.MethodGet, schemaRegistryURL+"/subjects", nil)
		if err != nil {
			return false
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()

		return resp.StatusCode == http.StatusOK
	}, 2*time.Minute, time.Second)
	t.Log("Schema Registry container is healthy")

	// Start datagen connect
	var connectURL string
	if connect {
		connectPort, err := integration.GetFreePort()
		require.NoError(t, err)

		connectContainer, err := testcontainers.Run(ctx, "cnfldemos/cp-server-connect-datagen:0.6.4-7.6.0",
			network.WithNetwork([]string{"connect"}, rpNet),
			testcontainers.WithExposedPorts("8083/tcp"),
			testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
				hc.PortBindings = mobynet.PortMap{
					mobynet.MustParsePort("8083/tcp"): []mobynet.PortBinding{{HostIP: netip.MustParseAddr("0.0.0.0"), HostPort: strconv.Itoa(connectPort)}},
				}
			}),
			testcontainers.WithEnv(map[string]string{
				"CONNECT_BOOTSTRAP_SERVERS":                   "broker:29092",
				"CONNECT_REST_ADVERTISED_HOST_NAME":           "connect",
				"CONNECT_GROUP_ID":                            "compose-connect-group",
				"CONNECT_CONFIG_STORAGE_TOPIC":                "docker-connect-configs",
				"CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR":   "1",
				"CONNECT_OFFSET_FLUSH_INTERVAL_MS":            "10000",
				"CONNECT_OFFSET_STORAGE_TOPIC":                "docker-connect-offsets",
				"CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR":   "1",
				"CONNECT_STATUS_STORAGE_TOPIC":                "docker-connect-status",
				"CONNECT_STATUS_STORAGE_REPLICATION_FACTOR":   "1",
				"CONNECT_KEY_CONVERTER":                       "org.apache.kafka.connect.storage.StringConverter",
				"CONNECT_VALUE_CONVERTER":                     "io.confluent.connect.avro.AvroConverter",
				"CONNECT_VALUE_CONVERTER_SCHEMA_REGISTRY_URL": "http://schema-registry:8081",
				"CLASSPATH":                            "/usr/share/java/monitoring-interceptors/monitoring-interceptors-8.0.0.jar",
				"CONNECT_PRODUCER_INTERCEPTOR_CLASSES": "io.confluent.monitoring.clients.interceptor.MonitoringProducerInterceptor",
				"CONNECT_CONSUMER_INTERCEPTOR_CLASSES": "io.confluent.monitoring.clients.interceptor.MonitoringConsumerInterceptor",
				"CONNECT_PLUGIN_PATH":                  "/usr/share/java,/usr/share/confluent-hub-components",
			}),
			testcontainers.WithWaitStrategy(
				wait.ForListeningPort("8083/tcp").WithStartupTimeout(3*time.Minute),
			),
		)
		testcontainers.CleanupContainer(t, connectContainer)
		require.NoError(t, err)

		connectURL = fmt.Sprintf("http://localhost:%d", connectPort)

		// Wait for Kafka Connect to be healthy
		require.Eventually(t, func() bool {
			ctx2, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			req, err := http.NewRequestWithContext(ctx2, http.MethodGet, connectURL, nil)
			if err != nil {
				return false
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return false
			}
			defer resp.Body.Close()

			return resp.StatusCode == http.StatusOK
		}, 3*time.Minute, time.Second)
		t.Log("Kafka Connect container is healthy")
	}

	// Create Kafka client and admin
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokerAddr),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	admin := kadm.NewClient(client)

	return EmbeddedConfluentCluster{
		BrokerAddr:        brokerAddr,
		SchemaRegistryURL: schemaRegistryURL,
		Client:            client,
		Admin:             admin,
		t:                 t,
		ConnectURL:        connectURL,
	}
}

// createConnector creates a Kafka Connect connector via REST API.
func createConnector(ctx context.Context, connectURL, name string, config map[string]any) error {
	configJSON, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}

	url := fmt.Sprintf("%s/connectors/%s/config", connectURL, name)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(configJSON))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("create connector failed, status: %d, body: %s", resp.StatusCode, string(body))
	}

	return nil
}
