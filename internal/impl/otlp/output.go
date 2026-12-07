// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package otlp

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Jeffail/shutdown"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/redpanda-data/benthos/v4/public/service"
)

type otlpOutput struct {
	log     *service.Logger
	mgr     *service.Resources
	shutSig *shutdown.Signaller

	// acceptPartialSuccess treats a request as delivered when the collector
	// rejected part of it.
	acceptPartialSuccess bool
	// rejectedLog and warningLog limit the two warnings for a partial
	// success, which a collector would otherwise cause for every batch. They
	// are separate so that a warning does not hide rejected items.
	rejectedLog *rate.Sometimes
	warningLog  *rate.Sometimes
}

func newOTLPOutput(pConf *service.ParsedConfig, mgr *service.Resources) (otlpOutput, error) {
	partialSuccess, err := pConf.FieldString(fieldPartialSuccess)
	if err != nil {
		return otlpOutput{}, err
	}
	return otlpOutput{
		log:     mgr.Logger(),
		mgr:     mgr,
		shutSig: shutdown.NewSignaller(),

		acceptPartialSuccess: partialSuccess == partialSuccessAccept,
		rejectedLog:          &rate.Sometimes{Interval: time.Minute},
		warningLog:           &rate.Sometimes{Interval: time.Minute},
	}, nil
}

// partialSuccess handles the partial success part of an export response:
// the number of items the collector rejected, and its message. signal and
// items name what was exported, such as "traces" and "spans".
func (o *otlpOutput) partialSuccess(signal, items string, rejected int64, message string) error {
	if rejected <= 0 && message == "" {
		return nil
	}
	if rejected > 0 && !o.acceptPartialSuccess {
		return fmt.Errorf("export %s: %d %s were rejected by the collector: %s", signal, rejected, items, message)
	}
	if rejected > 0 {
		o.rejectedLog.Do(func() {
			o.log.Warnf("Treating %s export as delivered: the collector rejected %d %s, which are lost. This is logged at most once a minute: %s",
				signal, rejected, items, cleanErrorText(message))
		})
		return nil
	}
	o.warningLog.Do(func() {
		o.log.Warnf("The collector accepted a %s export with a warning. This is logged at most once a minute: %s",
			signal, cleanErrorText(message))
	})
	return nil
}

var jsonUnmarshalOptions = protojson.UnmarshalOptions{DiscardUnknown: true}

// signalTypes is the order in which the parts of a batch are sent.
var signalTypes = []SignalType{SignalTypeTrace, SignalTypeLog, SignalTypeMetric}

// writeBySignalType calls send once for each signal type in the batch, with
// the messages of that type in their order. A batch does not have to hold
// one signal type: an OTLP input emits all three, and batching merges them.
//
// When the batch holds more than one type and a send fails, only the
// messages of that type are marked as failed, so the ones the collector took
// are not sent again.
func writeBySignalType(batch service.MessageBatch, send func(SignalType, service.MessageBatch) error) error {
	if len(batch) == 0 {
		return errors.New("empty batch")
	}

	indexes := map[SignalType][]int{}
	for i, msg := range batch {
		v, exists := msg.MetaGet(MetadataKeySignalType)
		if !exists {
			return fmt.Errorf("message %d: missing %s metadata", i, MetadataKeySignalType)
		}
		signalType := SignalType(v)
		if !slices.Contains(signalTypes, signalType) {
			return fmt.Errorf("message %d: unknown signal_type: %s", i, v)
		}
		indexes[signalType] = append(indexes[signalType], i)
	}

	if len(indexes) == 1 {
		for signalType := range indexes {
			return send(signalType, batch)
		}
	}

	var batchErr *service.BatchError
	for _, signalType := range signalTypes {
		idx := indexes[signalType]
		if len(idx) == 0 {
			continue
		}
		part := make(service.MessageBatch, len(idx))
		for j, i := range idx {
			part[j] = batch[i]
		}
		err := send(signalType, part)
		if err == nil {
			continue
		}
		// Message numbers in err count within the messages of this type.
		err = fmt.Errorf("%s messages of the batch: %w", signalType, err)
		if batchErr == nil {
			batchErr = service.NewBatchError(batch, err)
		}
		for _, i := range idx {
			batchErr = batchErr.Failed(i, err)
		}
	}
	if batchErr != nil {
		return batchErr
	}
	return nil
}

// unmarshalBatch converts a batch of messages into a slice of protobuf messages.
// T must be a protobuf message type (pb.Span, pb.LogRecord, or pb.Metric).
// P must be a pointer to T that implements proto.Message.
//
// Automatically detects encoding by trying JSON first, then falling back to
// protobuf. A JSON field or enum value name the type does not have is
// dropped, as the protobuf decoding of an unknown field never fails either:
// the messages can come from a schema that has gained fields. A JSON message
// with no known field at all is rejected, since it is not of this type.
func unmarshalBatch[T any, P interface {
	*T
	proto.Message
}](batch service.MessageBatch, typeName string) ([]T, error) {
	results := make([]T, len(batch))

	for i, msg := range batch {
		msgBytes, err := msg.AsBytes()
		if err != nil {
			return nil, fmt.Errorf("message %d: getting bytes: %w", i, err)
		}

		ptr := P(&results[i])
		jsonErr := jsonUnmarshalOptions.Unmarshal(msgBytes, ptr)
		if jsonErr == nil {
			if proto.Size(ptr) == 0 {
				return nil, fmt.Errorf("message %d: unmarshalling %s: message has no field of this type", i, typeName)
			}
			continue
		}
		if pbErr := proto.Unmarshal(msgBytes, ptr); pbErr != nil {
			if json.Valid(msgBytes) {
				// The message is JSON, so the protobuf error says nothing.
				return nil, fmt.Errorf("message %d: unmarshalling %s: %w", i, typeName, jsonErr)
			}
			return nil, fmt.Errorf("message %d: unmarshalling %s: %w", i, typeName, errors.Join(jsonErr, pbErr))
		}
	}

	return results, nil
}

const (
	fieldInterpolateHeaderValues = "interpolate_header_values"
	fieldPartialSuccess          = "partial_success"

	partialSuccessReject = "reject"
	partialSuccessAccept = "accept"
)

// partialSuccessField is the field of the HTTP and gRPC outputs that says
// what to do when the collector rejects part of a request.
func partialSuccessField() *service.ConfigField {
	return service.NewStringAnnotatedEnumField(fieldPartialSuccess, map[string]string{
		partialSuccessReject: "Fail the messages of the request. They are sent again, including the ones the collector accepted. A rejection that is permanent repeats until another output, such as a `fallback`, takes the messages.",
		partialSuccessAccept: "Treat the request as delivered, and log a warning with the rejected count and the message of the collector, at most once a minute. The rejected items are lost.",
	}).
		Description("What to do when the collector accepts a request but reports that it rejected some of the spans, log records or data points. The response does not say which ones.").
		Default(partialSuccessReject).
		Advanced().
		Version("4.122.0")
}

// interpolateHeaderValuesField is the field of the HTTP and gRPC outputs that
// turns interpolation of the `headers` values on or off.
func interpolateHeaderValuesField() *service.ConfigField {
	return service.NewBoolField(fieldInterpolateHeaderValues).
		Description("Whether the values of `headers` support interpolation functions. Set this to `false` when a header value comes from a source that the author of the config does not control, such as a secret that another person sets. The values are then sent as they are.").
		Default(true).
		Advanced().
		Version("4.122.0")
}
