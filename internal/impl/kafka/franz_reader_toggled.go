// Copyright 2024 Redpanda Data, Inc.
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
	"github.com/Jeffail/shutdown"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	krtFieldUnordered                = "unordered_processing"
	krtFieldUnorderedEnabled         = "enabled"
	krtFieldUnorderedCheckpointLimit = "checkpoint_limit"
	krtFieldUnorderedBatching        = "batching"
)

// franzCheckpointLimitField returns the checkpoint limit field shared by the
// unordered franz-go reader and the unordered processing mode of the toggled
// reader.
func franzCheckpointLimitField(name string) *service.ConfigField {
	return service.NewIntField(name).
		Description("The maximum number of messages that are processed in parallel inside the same partition before back pressure is applied.\n\nWhen a message with a specific offset is delivered to the output, the offset is only committed when all messages of previous offsets have also been delivered. This behavior ensures at-least-once delivery guarantees. However, in the event of crashes or server faults, it also increases the likelihood of duplicates. To decrease this risk, reduce the `checkpoint_limit` value.").
		ShortDescription("How many messages of the same partition may be processed in parallel before back pressure is applied.").
		Default(1024)
}

// FranzReaderToggledConfigFields returns config fields for customising the
// behaviour of kafka reader with a toggle between ordered and unordered
// processing.
func FranzReaderToggledConfigFields() []*service.ConfigField {
	return append(
		FranzReaderOrderedConfigFields(),
		service.NewObjectField(krtFieldUnordered,
			service.NewBoolField(krtFieldUnorderedEnabled).
				Description("Whether to enable the unordered processing of messages from a given partition.").
				Default(false),
			franzCheckpointLimitField(krtFieldUnorderedCheckpointLimit),
			service.NewBatchPolicyField(krtFieldUnorderedBatching).
				Description("Allows you to configure a xref:configuration:batching.adoc[batching policy] that applies to individual topic partitions in order to batch messages together before flushing them for processing. Batching can be beneficial for performance and useful for windowed processing, and doing so preserves the ordering of topic partitions.").
				ShortDescription("Batching policy applied per topic partition, grouping messages before they are flushed for processing."),
		).
			Description("Allows consumers to process messages of any given partition in parallel, which may result in unordered processing. This option enables asynchronous publishing at the output level. The maximum parallelization of each partition is determined by the `checkpoint_limit` field.").Version("4.68.0").
			ShortDescription("Allow parallel, and therefore unordered, processing of messages within a single partition.").
			Advanced(),
	)
}

// NewFranzReaderToggledFromConfig attempts to instantiate a new franz reader
// from a parsed config using fields that allow for toggling between ordered
// and unordered modes.
func NewFranzReaderToggledFromConfig(conf *service.ParsedConfig, res *service.Resources, optsFn func() ([]kgo.Opt, error)) (service.BatchInput, error) {
	unorderedConf := conf.Namespace(krtFieldUnordered)

	unordered, err := unorderedConf.FieldBool(krtFieldUnorderedEnabled)
	if err != nil {
		return nil, err
	}
	if unordered {
		f := FranzReaderUnordered{
			res:     res,
			log:     res.Logger(),
			shutSig: shutdown.NewSignaller(),

			clientOpts:         optsFn,
			franzRecordToMsgFn: FranzRecordToMessageV1,

			// The toggled reader is only used by Redpanda branded inputs, and
			// toggling unordered processing must not change the name of the
			// consumer lag gauge, otherwise enabling it silently breaks lag
			// dashboards and alerts. Hence we deliberately use the Redpanda
			// name here rather than the default of the unordered reader.
			lagMetricName: lagMetricNameRedpanda,
		}

		var err error
		if f.checkpointLimit, err = unorderedConf.FieldInt(krtFieldUnorderedCheckpointLimit); err != nil {
			return nil, err
		}

		if f.batchPolicy, err = unorderedConf.FieldBatchPolicy(krtFieldUnorderedBatching); err != nil {
			return nil, err
		}

		f.consumerGroup, _ = conf.FieldString(kroFieldConsumerGroup)
		f.uncommittedFromLogStart = readsUncommittedFromLogStart(conf)

		if f.commitPeriod, err = conf.FieldDuration(kroFieldCommitPeriod); err != nil {
			return nil, err
		}

		if f.topicLagRefreshPeriod, err = conf.FieldDuration(kroFieldTopicLagRefreshPeriod); err != nil {
			return nil, err
		}

		return &f, nil
	}

	return NewFranzReaderOrderedFromConfig(conf, res, optsFn)
}
