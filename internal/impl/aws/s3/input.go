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

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jeffail/gabs/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/Jeffail/shutdown"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/codec"

	baws "github.com/redpanda-data/connect/v4/internal/impl/aws"
	"github.com/redpanda-data/connect/v4/internal/impl/aws/config"
)

const (
	// S3 Input SQS Fields
	s3iSQSFieldURL                 = "url"
	s3iSQSFieldEndpoint            = "endpoint"
	s3iSQSFieldEnvelopePath        = "envelope_path"
	s3iSQSFieldKeyPath             = "key_path"
	s3iSQSFieldBucketPath          = "bucket_path"
	s3iSQSFieldDelayPeriod         = "delay_period"
	s3iSQSFieldMaxMessages         = "max_messages"
	s3iSQSFieldWaitTimeSeconds     = "wait_time_seconds"
	s3iSQSNackVisibilityTimeout    = "nack_visibility_timeout"
	s3iSQSFieldZeroKeyWarnInterval = "zero_key_warn_interval"
	s3iSQSFieldMessageTimeout      = "message_timeout"

	// S3 Input Fields
	s3iFieldBucket             = "bucket"
	s3iFieldPrefix             = "prefix"
	s3iFieldForcePathStyleURLs = "force_path_style_urls"
	s3iFieldDeleteObjects      = "delete_objects"
	s3iFieldSQS                = "sqs"
)

type s3iSQSConfig struct {
	URL                 string
	Endpoint            string
	EnvelopePath        string
	KeyPath             string
	BucketPath          string
	DelayPeriod         string
	MaxMessages         int64
	WaitTimeSeconds     int64
	VisibilityTimeout   int32
	ZeroKeyWarnInterval time.Duration
	MessageTimeout      time.Duration
}

func s3iSQSConfigFromParsed(pConf *service.ParsedConfig) (conf s3iSQSConfig, err error) {
	if conf.URL, err = pConf.FieldString(s3iSQSFieldURL); err != nil {
		return
	}
	if conf.Endpoint, err = pConf.FieldString(s3iSQSFieldEndpoint); err != nil {
		return
	}
	if conf.EnvelopePath, err = pConf.FieldString(s3iSQSFieldEnvelopePath); err != nil {
		return
	}
	if conf.KeyPath, err = pConf.FieldString(s3iSQSFieldKeyPath); err != nil {
		return
	}
	if conf.BucketPath, err = pConf.FieldString(s3iSQSFieldBucketPath); err != nil {
		return
	}
	if conf.DelayPeriod, err = pConf.FieldString(s3iSQSFieldDelayPeriod); err != nil {
		return
	}
	if conf.MaxMessages, err = baws.Int64Field(pConf, s3iSQSFieldMaxMessages); err != nil {
		return
	}
	if conf.WaitTimeSeconds, err = baws.Int64Field(pConf, s3iSQSFieldWaitTimeSeconds); err != nil {
		return
	}
	if conf.VisibilityTimeout, err = baws.Int32Field(pConf, s3iSQSNackVisibilityTimeout); err != nil {
		return
	}
	if conf.ZeroKeyWarnInterval, err = pConf.FieldDuration(s3iSQSFieldZeroKeyWarnInterval); err != nil {
		return
	}
	if conf.MessageTimeout, err = pConf.FieldDuration(s3iSQSFieldMessageTimeout); err != nil {
		return
	}
	return
}

type s3iConfig struct {
	Bucket             string
	Prefix             string
	ForcePathStyleURLs bool
	DeleteObjects      bool
	SQS                s3iSQSConfig
	CodecCtor          codec.DeprecatedFallbackCodec
}

func s3iConfigFromParsed(pConf *service.ParsedConfig) (conf s3iConfig, err error) {
	if conf.Bucket, err = pConf.FieldString(s3iFieldBucket); err != nil {
		return
	}
	if conf.Prefix, err = pConf.FieldString(s3iFieldPrefix); err != nil {
		return
	}
	if conf.CodecCtor, err = codec.DeprecatedCodecFromParsed(pConf); err != nil {
		return
	}
	if conf.ForcePathStyleURLs, err = pConf.FieldBool(s3iFieldForcePathStyleURLs); err != nil {
		return
	}
	if conf.DeleteObjects, err = pConf.FieldBool(s3iFieldDeleteObjects); err != nil {
		return
	}
	if pConf.Contains(s3iFieldSQS) {
		if conf.SQS, err = s3iSQSConfigFromParsed(pConf.Namespace(s3iFieldSQS)); err != nil {
			return
		}
	}
	return
}

func s3InputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Stable().
		Categories("Services", "AWS").
		Summary(`Downloads objects within an Amazon S3 bucket, optionally filtered by a prefix, either by walking the items in the bucket or by streaming upload notifications in realtime.`).
		Description(`
== Stream objects on upload with SQS

A common pattern for consuming S3 objects is to emit upload notification events from the bucket either directly to an SQS queue, or to an SNS topic that is consumed by an SQS queue, and then have your consumer listen for events which prompt it to download the newly uploaded objects. More information about this pattern and how to set it up can be found at in the https://docs.aws.amazon.com/AmazonS3/latest/dev/ways-to-add-notification-config-to-bucket.html[Amazon S3 docs].

Redpanda Connect is able to follow this pattern when you configure an `+"`sqs.url`"+`, where it consumes events from SQS and only downloads object keys received within those events. In order for this to work Redpanda Connect needs to know where within the event the key and bucket names can be found, specified as xref:configuration:field_paths.adoc[dot paths] with the fields `+"`sqs.key_path` and `sqs.bucket_path`"+`. The default values for these fields should already be correct when following the guide above.

If your notification events are being routed to SQS via an SNS topic then the events will be enveloped by SNS, in which case you also need to specify the field `+"`sqs.envelope_path`"+`, which in the case of SNS to SQS will usually be `+"`Message`"+`.

When using SQS please make sure you have sensible values for `+"`sqs.max_messages`"+` and also the visibility timeout of the queue itself. When Redpanda Connect consumes an S3 object the SQS message that triggered it is not deleted until the S3 object has been sent onwards. This ensures at-least-once crash resiliency, but also means that if the S3 object takes longer to process than the visibility timeout of your queue then the same objects might be processed multiple times.

Amazon S3 sends an `+"`s3:TestEvent`"+` notification whenever a bucket's event configuration is saved, to verify the queue is reachable. Redpanda Connect detects these (including via an SNS envelope) and deletes them automatically. Any other message with no extractable target key, for example due to a misconfigured `+"`sqs.key_path`"+`/`+"`sqs.bucket_path`"+`, is logged as a warning and left on the queue instead.

== Download large files

When downloading large files it's often necessary to process it in streamed parts in order to avoid loading the entire file in memory at a given time. In order to do this a `+"<<scanner, `scanner`>>"+` can be specified that determines how to break the input into smaller individual messages.

== S3-compatible storage

To consume from an S3-compatible storage service, such as Cloudflare R2, MinIO, or DigitalOcean Spaces, set `+"`endpoint`"+` to the URL of the service. Many of these services also require `+"`force_path_style_urls`"+` to be `+"`true`"+`. For example, to consume from Cloudflare R2, set `+"`endpoint`"+` to your account's R2 endpoint URL, set `+"`region`"+` to `+"`auto`"+`, and enable `+"`force_path_style_urls`"+`:

`+"```yaml"+`
input:
  aws_s3:
    bucket: r2-bucket
    endpoint: https://<account-id>.r2.cloudflarestorage.com
    force_path_style_urls: true
    region: auto
    credentials:
      id: <r2-access-key-id>
      secret: <r2-secret-access-key>
`+"```"+`

To find your account ID and generate R2 API credentials, see https://developers.cloudflare.com/r2/api/tokens/[Cloudflare R2 authentication^].

[[credentials-overview]]
== Credentials

By default Redpanda Connect will use a shared credentials file when connecting to AWS services. It's also possible to set them explicitly at the component level, allowing you to transfer data across accounts. You can find out more in xref:guides:cloud/aws.adoc[AWS credentials].

== Metadata

This input adds the following metadata fields to each message:

- `+"`s3_key`"+`
- `+"`s3_bucket`"+`
- `+"`s3_last_modified_unix`"+`
- `+"`s3_last_modified`"+` (RFC3339)
- `+"`s3_content_type`"+`
- `+"`s3_content_encoding`"+`
- `+"`s3_version_id`"+`
- All user defined metadata

You can access these metadata fields using xref:configuration:interpolation.adoc#bloblang-queries[function interpolation]. Note that user defined metadata is case insensitive within AWS, and it is likely that the keys will be received in a capitalized form, if you wish to make them consistent you can map all metadata keys to lower or uppercase using a Bloblang mapping such as `+"`meta = meta().map_each_key(key -> key.lowercase())`"+`.`).
		Fields(
			service.NewStringField(s3iFieldBucket).
				Description("The name of the bucket to consume from, such as `my-bucket`. Use the bucket name, not its ARN. If the field `sqs.url` is specified this field is optional.").
				ShortDescription("The bucket to consume from. Optional when sqs.url is specified.").
				Default(""),
			service.NewStringField(s3iFieldPrefix).
				Description("An optional path prefix, if set only objects with the prefix are consumed when walking a bucket. This field accepts a single prefix. To consume objects under several prefixes in the same bucket, use one `aws_s3` input for each prefix in a xref:components:inputs/broker.adoc[`broker` input].").
				Default(""),
		).
		Fields(config.SessionFields()...).
		Fields(
			service.NewBoolField(s3iFieldForcePathStyleURLs).
				Description("Forces the client API to use path style URLs for downloading keys, which is often required when connecting to custom endpoints.").
				ShortDescription("Use path style URLs when downloading keys, often required for custom endpoints.").
				Default(false).
				Advanced(),
			service.NewBoolField(s3iFieldDeleteObjects).
				Description("Whether to delete each object from its S3 bucket after all of its messages are acknowledged successfully. Objects whose messages fail to process are left in the bucket.").
				Default(false).
				Advanced(),
		).
		Fields(codec.DeprecatedCodecFields("to_the_end")...).
		Fields(
			service.NewObjectField(s3iFieldSQS,
				service.NewStringField(s3iSQSFieldURL).
					Description("An optional SQS URL to connect to. When specified this queue will control which objects are downloaded.").
					Default(""),
				service.NewStringField(s3iSQSFieldEndpoint).
					Description("A custom endpoint to use when connecting to SQS.").
					Default("").
					Advanced(),
				service.NewStringField(s3iSQSFieldKeyPath).
					Description("A xref:configuration:field_paths.adoc[dot path] whereby object keys are found in SQS messages.").
					ShortDescription("A dot path locating object keys within SQS messages.").
					Default("Records.*.s3.object.key"),
				service.NewStringField(s3iSQSFieldBucketPath).
					Description("A xref:configuration:field_paths.adoc[dot path] whereby the bucket name can be found in SQS messages.").
					ShortDescription("A dot path locating the bucket name within SQS messages.").
					Default("Records.*.s3.bucket.name"),
				service.NewStringField(s3iSQSFieldEnvelopePath).
					Description("A xref:configuration:field_paths.adoc[dot path] of a field to extract an enveloped JSON payload for further extracting the key and bucket from SQS messages. This is specifically useful when subscribing an SQS queue to an SNS topic that receives bucket events.").
					ShortDescription("Dot path to a field holding an enveloped JSON payload, from which the key and bucket are extracted.").
					Default("").
					Example("Message"),
				service.NewStringField(s3iSQSFieldDelayPeriod).
					Description("An optional period of time to wait from when a notification was originally sent to when the target key download is attempted.").
					ShortDescription("How long to wait after a notification was sent before attempting the target key download.").
					Example("10s").
					Example("5m").
					Default("").
					Advanced(),
				service.NewIntField(s3iSQSFieldMaxMessages).
					Description("The maximum number of SQS messages to consume from each request.").
					Default(10).
					Advanced(),
				service.NewIntField(s3iSQSFieldWaitTimeSeconds).
					Description("Whether to set the wait time. Enabling this activates long-polling. Valid values: 0 to 20.").Version("4.17.0").
					Default(0).
					Advanced(),
				service.NewIntField(s3iSQSNackVisibilityTimeout).
					Description("Custom SQS Nack Visibility timeout in seconds. Default is 0").Version("4.78.0").
					Default(0).
					Optional(),
				service.NewDurationField(s3iSQSFieldZeroKeyWarnInterval).
					Description("A message from which no target key can be extracted (for example, due to a misconfigured `key_path`/`bucket_path`) is never deleted, so it's redelivered and re-evaluated repeatedly until the underlying issue is fixed. This field limits how often that condition is logged as a warning, to avoid flooding the logs; every occurrence is still logged at debug level. Set to `0s` to warn on every occurrence.").Version("4.103.2").
					ShortDescription("How often to repeat the warning for a message with no extractable target key.").
					Example("10s").
					Example("0s").
					Default("30s").
					LintRule(`root = if this.parse_duration().catch(0) < 0 { [ "`+s3iSQSFieldZeroKeyWarnInterval+` must not be negative" ] }`).
					Advanced(),
				service.NewDurationField(s3iSQSFieldMessageTimeout).
					Description("The amount of time to keep an in-flight SQS notification hidden while its S3 object is being processed. When greater than zero this sets the visibility timeout on each received notification and periodically refreshes it (when half of the timeout has elapsed) via `ChangeMessageVisibility` until every record scanned from the object has been acked or nacked. This prevents the object from being redelivered and reprocessed when downloading, scanning and downstream delivery take longer than the queue's own visibility timeout. The default of `0s` disables this behaviour, preserving the queue's visibility timeout as the only deadline.").Version("4.121.0").
					Default("0s").
					Advanced(),
			).
				Description("Consume SQS messages in order to trigger key downloads.").
				Optional(),
		)
}

func init() {
	service.MustRegisterBatchInput("aws_s3", s3InputSpec(),
		func(pConf *service.ParsedConfig, res *service.Resources) (service.BatchInput, error) {
			conf, err := s3iConfigFromParsed(pConf)
			if err != nil {
				return nil, err
			}

			sess, err := baws.GetSession(context.Background(), pConf)
			if err != nil {
				return nil, err
			}

			var rdr service.BatchInput
			if rdr, err = newAmazonS3Reader(conf, sess, res); err != nil {
				return nil, err
			}

			// If we're not pulling events directly from an SQS queue then
			// there's no concept of propagating nacks upstream, therefore wrap
			// our reader within a preserver in order to retry indefinitely.
			if conf.SQS.URL == "" {
				rdr = service.AutoRetryNacksBatched(rdr)
			}
			return rdr, nil
		})
}

//------------------------------------------------------------------------------

type s3ObjectTarget struct {
	key            string
	bucket         string
	notificationAt time.Time

	ackFn func(context.Context, error) error
}

func newS3ObjectTarget(key, bucket string, notificationAt time.Time, ackFn service.AckFunc) *s3ObjectTarget {
	if ackFn == nil {
		ackFn = func(context.Context, error) error {
			return nil
		}
	}
	return &s3ObjectTarget{key: key, bucket: bucket, notificationAt: notificationAt, ackFn: ackFn}
}

type s3ObjectTargetReader interface {
	Pop(ctx context.Context) (*s3ObjectTarget, error)
	Close(ctx context.Context) error
}

//------------------------------------------------------------------------------

func deleteS3ObjectAckFn(
	s3Client *s3.Client,
	bucket, key string,
	del bool,
	prev service.AckFunc,
) service.AckFunc {
	return func(ctx context.Context, err error) error {
		if prev != nil {
			if aerr := prev(ctx, err); aerr != nil {
				return aerr
			}
		}
		if !del || err != nil {
			return nil
		}
		_, aerr := s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: &bucket,
			Key:    &key,
		})
		return aerr
	}
}

//------------------------------------------------------------------------------

type staticTargetReader struct {
	pending    []*s3ObjectTarget
	s3         *s3.Client
	conf       s3iConfig
	startAfter *string
}

func newStaticTargetReader(
	ctx context.Context,
	conf s3iConfig,
	s3Client *s3.Client,
) (*staticTargetReader, error) {
	maxKeys := int32(100)
	listInput := &s3.ListObjectsV2Input{
		Bucket:  &conf.Bucket,
		MaxKeys: &maxKeys,
	}
	if conf.Prefix != "" {
		listInput.Prefix = &conf.Prefix
	}
	output, err := s3Client.ListObjectsV2(ctx, listInput)
	if err != nil {
		return nil, fmt.Errorf("listing objects: %v", err)
	}
	staticKeys := staticTargetReader{
		s3:   s3Client,
		conf: conf,
	}
	for _, obj := range output.Contents {
		ackFn := deleteS3ObjectAckFn(s3Client, conf.Bucket, *obj.Key, conf.DeleteObjects, nil)
		staticKeys.pending = append(staticKeys.pending, newS3ObjectTarget(*obj.Key, conf.Bucket, time.Time{}, ackFn))
	}
	if len(output.Contents) > 0 {
		staticKeys.startAfter = output.Contents[len(output.Contents)-1].Key
	}
	return &staticKeys, nil
}

func (s *staticTargetReader) Pop(ctx context.Context) (*s3ObjectTarget, error) {
	maxKeys := int32(100)
	if len(s.pending) == 0 && s.startAfter != nil {
		s.pending = nil
		listInput := &s3.ListObjectsV2Input{
			Bucket:     &s.conf.Bucket,
			MaxKeys:    &maxKeys,
			StartAfter: s.startAfter,
		}
		if s.conf.Prefix != "" {
			listInput.Prefix = &s.conf.Prefix
		}
		output, err := s.s3.ListObjectsV2(ctx, listInput)
		if err != nil {
			return nil, fmt.Errorf("listing objects: %v", err)
		}
		for _, obj := range output.Contents {
			ackFn := deleteS3ObjectAckFn(s.s3, s.conf.Bucket, *obj.Key, s.conf.DeleteObjects, nil)
			s.pending = append(s.pending, newS3ObjectTarget(*obj.Key, s.conf.Bucket, time.Time{}, ackFn))
		}
		if len(output.Contents) > 0 {
			s.startAfter = output.Contents[len(output.Contents)-1].Key
		}
	}
	if len(s.pending) == 0 {
		return nil, io.EOF
	}
	obj := s.pending[0]
	s.pending = s.pending[1:]
	return obj, nil
}

func (staticTargetReader) Close(context.Context) error {
	return nil
}

//------------------------------------------------------------------------------

// sqsInFlightHandle is a single SQS notification whose S3 object is still being
// processed and whose visibility timeout must be periodically refreshed.
type sqsInFlightHandle struct {
	id            string
	receiptHandle string
	deadline      time.Time
}

// sqsInFlightTracker keeps the receipt handles of SQS notifications that are
// currently being processed so that their visibility timeout can be refreshed
// until every record derived from the object has been acked or nacked.
//
// Unlike the aws_sqs input there is no max-outstanding limit here: the s3 input
// pulls a single bounded batch of notifications at a time, so a plain mutex-
// guarded map is sufficient and we never need to block the receiver.
type sqsInFlightTracker struct {
	mu      sync.Mutex
	handles map[string]*sqsInFlightHandle
	timeout time.Duration
}

func newSQSInFlightTracker(timeout time.Duration) *sqsInFlightTracker {
	return &sqsInFlightTracker{
		handles: map[string]*sqsInFlightHandle{},
		timeout: timeout,
	}
}

func (t *sqsInFlightTracker) Add(id, receiptHandle string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handles[id] = &sqsInFlightHandle{
		id:            id,
		receiptHandle: receiptHandle,
		deadline:      time.Now().Add(t.timeout),
	}
}

func (t *sqsInFlightTracker) Remove(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.handles, id)
}

// PullToRefresh returns visibility-change entries for every tracked handle that
// is within half of the timeout of expiring, resetting each returned handle's
// deadline to now+timeout.
func (t *sqsInFlightTracker) PullToRefresh(now time.Time) []sqstypes.ChangeMessageVisibilityBatchRequestEntry {
	t.mu.Lock()
	defer t.mu.Unlock()

	var entries []sqstypes.ChangeMessageVisibilityBatchRequestEntry
	for _, h := range t.handles {
		if h.deadline.Sub(now) > t.timeout/2 {
			continue
		}
		h.deadline = now.Add(t.timeout)
		entries = append(entries, sqstypes.ChangeMessageVisibilityBatchRequestEntry{
			Id:                aws.String(h.id),
			ReceiptHandle:     aws.String(h.receiptHandle),
			VisibilityTimeout: int32(t.timeout.Seconds()),
		})
	}
	return entries
}

type sqsTargetReader struct {
	conf s3iConfig
	log  *service.Logger
	sqs  *sqs.Client
	s3   *s3.Client

	nextRequest time.Time

	pending []*s3ObjectTarget

	lastZeroKeyWarnAt time.Time

	// tracker and closeSignal are only set when sqs.message_timeout > 0, in
	// which case a background goroutine refreshes the visibility timeout of
	// in-flight notifications.
	tracker     *sqsInFlightTracker
	closeSignal *shutdown.Signaller
}

func newSQSTargetReader(
	conf s3iConfig,
	log *service.Logger,
	s3 *s3.Client,
	sqs *sqs.Client,
) *sqsTargetReader {
	r := &sqsTargetReader{conf: conf, log: log, sqs: sqs, s3: s3, nextRequest: time.Time{}, pending: nil}
	if conf.SQS.MessageTimeout > 0 {
		r.tracker = newSQSInFlightTracker(conf.SQS.MessageTimeout)
		r.closeSignal = shutdown.NewSignaller()
		go r.refreshLoop()
	}
	return r
}

// refreshLoop periodically extends the visibility timeout of every in-flight
// SQS notification so that slow/large objects are not redelivered while still
// being processed. It runs only when sqs.message_timeout > 0.
func (s *sqsTargetReader) refreshLoop() {
	defer s.closeSignal.TriggerHasStopped()

	ctx, done := s.closeSignal.HardStopCtx(context.Background())
	defer done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshInFlight(ctx)
		}
	}
}

func (s *sqsTargetReader) refreshInFlight(ctx context.Context) {
	entries := s.tracker.PullToRefresh(time.Now())
	for len(entries) > 0 {
		var batch []sqstypes.ChangeMessageVisibilityBatchRequestEntry
		if len(entries) > 10 {
			batch, entries = entries[:10], entries[10:]
		} else {
			batch, entries = entries, nil
		}
		if _, err := s.sqs.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{
			QueueUrl: aws.String(s.conf.SQS.URL),
			Entries:  batch,
		}); err != nil {
			// Tolerate the race where a notification is acked/nacked at the same
			// time as a refresh: the handle becomes invalid but no harm is done.
			s.log.Debugf("Failed to refresh SQS visibility timeout for in-flight S3 notifications: %v", err)
		}
	}
}

func (s *sqsTargetReader) trackMessage(msg sqstypes.Message) {
	if s.tracker != nil && msg.MessageId != nil && msg.ReceiptHandle != nil {
		s.tracker.Add(*msg.MessageId, *msg.ReceiptHandle)
	}
}

func (s *sqsTargetReader) untrackMessage(msg sqstypes.Message) {
	if s.tracker != nil && msg.MessageId != nil {
		s.tracker.Remove(*msg.MessageId)
	}
}

func (s *sqsTargetReader) Pop(ctx context.Context) (*s3ObjectTarget, error) {
	if len(s.pending) > 0 {
		t := s.pending[0]
		s.pending = s.pending[1:]
		return t, nil
	}

	if !s.nextRequest.IsZero() {
		if until := time.Until(s.nextRequest); until > 0 {
			select {
			case <-time.After(until):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	var err error
	if s.pending, err = s.readSQSEvents(ctx); err != nil {
		return nil, err
	}
	if len(s.pending) == 0 {
		s.nextRequest = time.Now().Add(time.Millisecond * 500)
		return nil, context.Canceled
	}
	s.nextRequest = time.Time{}
	t := s.pending[0]
	s.pending = s.pending[1:]
	return t, nil
}

func (s *sqsTargetReader) Close(ctx context.Context) error {
	if s.closeSignal != nil {
		s.closeSignal.TriggerHardStop()
		select {
		case <-s.closeSignal.HasStoppedChan():
		case <-ctx.Done():
		}
	}
	var err error
	for _, p := range s.pending {
		if aerr := p.ackFn(ctx, errors.New("service shutting down")); aerr != nil {
			err = aerr
		}
	}
	return err
}

func digStrsFromSlices(slice []any) []string {
	var strs []string
	for _, v := range slice {
		switch t := v.(type) {
		case []any:
			strs = append(strs, digStrsFromSlices(t)...)
		case string:
			strs = append(strs, t)
		}
	}
	return strs
}

func (s *sqsTargetReader) parseObjectPaths(sqsMsg *string) (*gabs.Container, []s3ObjectTarget, error) {
	gObj, err := gabs.ParseJSON([]byte(*sqsMsg))
	if err != nil {
		return nil, nil, fmt.Errorf("parsing SQS message: %v", err)
	}

	if s.conf.SQS.EnvelopePath != "" {
		d := gObj.Path(s.conf.SQS.EnvelopePath).Data()
		if str, ok := d.(string); ok {
			if gObj, err = gabs.ParseJSON([]byte(str)); err != nil {
				return nil, nil, fmt.Errorf("parsing enveloped message: %v", err)
			}
		} else {
			return nil, nil, fmt.Errorf("expected string at envelope path, found %T", d)
		}
	}

	var keys []string
	var buckets []string

	switch t := gObj.Path(s.conf.SQS.KeyPath).Data().(type) {
	case string:
		keys = []string{t}
	case []any:
		keys = digStrsFromSlices(t)
	}
	if s.conf.SQS.BucketPath != "" {
		switch t := gObj.Path(s.conf.SQS.BucketPath).Data().(type) {
		case string:
			buckets = []string{t}
		case []any:
			buckets = digStrsFromSlices(t)
		}
	}

	objects := make([]s3ObjectTarget, 0, len(keys))
	for i, key := range keys {
		if key, err = url.QueryUnescape(key); err != nil {
			return nil, nil, fmt.Errorf("parsing key from SQS message: %v", err)
		}
		bucket := s.conf.Bucket
		if len(buckets) > i {
			bucket = buckets[i]
		}
		if bucket == "" {
			return nil, nil, errors.New("required bucket was not found in SQS message")
		}
		objects = append(objects, s3ObjectTarget{
			key:    key,
			bucket: bucket,
		})
	}

	// return gabs.Container to save reparsing
	return gObj, objects, nil
}

func (s *sqsTargetReader) readSQSEvents(ctx context.Context) ([]*s3ObjectTarget, error) {
	var dudMessageHandles []sqstypes.ChangeMessageVisibilityBatchRequestEntry
	addDudFn := func(m sqstypes.Message) {
		dudMessageHandles = append(dudMessageHandles, sqstypes.ChangeMessageVisibilityBatchRequestEntry{
			Id:                m.MessageId,
			ReceiptHandle:     m.ReceiptHandle,
			VisibilityTimeout: 0,
		})
	}

	receiveInput := &sqs.ReceiveMessageInput{
		QueueUrl:            &s.conf.SQS.URL,
		MaxNumberOfMessages: int32(s.conf.SQS.MaxMessages),
		WaitTimeSeconds:     int32(s.conf.SQS.WaitTimeSeconds),
		MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{
			sqstypes.MessageSystemAttributeNameSentTimestamp,
		},
		MessageAttributeNames: []string{
			string(sqstypes.MessageSystemAttributeNameSentTimestamp),
		},
	}
	// When a processing heartbeat is enabled, hide each received notification for
	// the full message_timeout up front; the refresh loop then keeps it hidden.
	if s.conf.SQS.MessageTimeout > 0 {
		receiveInput.VisibilityTimeout = int32(s.conf.SQS.MessageTimeout.Seconds())
	}

	output, err := s.sqs.ReceiveMessage(ctx, receiveInput)
	if err != nil {
		return nil, err
	}

	var pendingObjects []*s3ObjectTarget

	for _, sqsMsg := range output.Messages {

		var notificationAt time.Time
		if rcvd, ok := sqsMsg.Attributes["SentTimestamp"]; ok {
			if millis, _ := strconv.Atoi(rcvd); millis > 0 {
				notificationAt = time.Unix(0, int64(millis*1e6))
			}
		}

		if sqsMsg.Body == nil {
			addDudFn(sqsMsg)
			s.log.Error("Received empty SQS message")
			continue
		}

		gObj, objects, err := s.parseObjectPaths(sqsMsg.Body)
		if err != nil {
			addDudFn(sqsMsg)
			s.log.Errorf("SQS extract key error: %v", err)
			continue
		}
		if len(objects) == 0 {
			if isS3TestEvent(gObj) {
				s.log.Debugf("Received S3 test event, deleting: %s", *sqsMsg.Body)
				if err := s.ackSQSMessage(ctx, sqsMsg); err != nil {
					s.log.Errorf("Failed to delete SQS test event message: %v", err)
				}
				continue
			}
			addDudFn(sqsMsg)
			if now := time.Now(); now.Sub(s.lastZeroKeyWarnAt) >= s.conf.SQS.ZeroKeyWarnInterval {
				s.lastZeroKeyWarnAt = now
				s.log.Warnf(
					"Extracted zero target keys from SQS message using key_path %q (bucket_path %q) - this likely indicates a misconfigured key_path/bucket_path, or an unrecognised notification event type: %s",
					s.conf.SQS.KeyPath, s.conf.SQS.BucketPath, *sqsMsg.Body,
				)
			} else {
				s.log.Debugf("Extracted zero target keys from SQS message: %s", *sqsMsg.Body)
			}
			continue
		}

		// Start refreshing this notification's visibility timeout (no-op when the
		// heartbeat is disabled); it is removed again once the object is fully
		// acked or nacked below, after which its receipt handle is invalid.
		s.trackMessage(sqsMsg)

		pendingAcks := int32(len(objects))
		var nackOnce sync.Once
		for _, object := range objects {
			ackOnce := sync.Once{}
			pendingObjects = append(pendingObjects, newS3ObjectTarget(
				object.key, object.bucket, notificationAt,
				deleteS3ObjectAckFn(
					s.s3, object.bucket, object.key, s.conf.DeleteObjects,
					func(ctx context.Context, err error) (aerr error) {
						keyNotFound := false
						if apiErr := smithy.APIError(nil); errors.As(err, &apiErr) {
							if _, ok := apiErr.(*s3types.NoSuchKey); ok {
								s.log.Warnf("Dropping SQS notification for missing key %q: %s", object.key, err)
								keyNotFound = true
							}
						}
						if err != nil && !keyNotFound {
							nackOnce.Do(func() {
								// Prevent future acks from triggering a delete.
								atomic.StoreInt32(&pendingAcks, -1)

								// Stop refreshing: the message is going back to the
								// queue and its receipt handle is about to be invalid.
								s.untrackMessage(sqsMsg)

								s.log.Debugf("Pushing SQS notification for key %q back into the queue due to error: %s", object.key, err)

								// It's possible that this is called for one message
								// at the _exact_ same time as another is acked, but
								// if the acked message triggers a full ack of the
								// origin message then even though it shouldn't be
								// possible, it's also harmless.
								aerr = s.nackSQSMessage(ctx, sqsMsg)
							})
						} else {
							ackOnce.Do(func() {
								if atomic.AddInt32(&pendingAcks, -1) == 0 {
									// Last record acked: stop refreshing before
									// deleting the message.
									s.untrackMessage(sqsMsg)
									aerr = s.ackSQSMessage(ctx, sqsMsg)
								}
							})
						}
						return
					},
				),
			))
		}
	}

	// Discard any SQS messages not associated with a target file.
	for len(dudMessageHandles) > 0 {
		input := sqs.ChangeMessageVisibilityBatchInput{
			QueueUrl: aws.String(s.conf.SQS.URL),
			Entries:  dudMessageHandles,
		}

		// trim input entries to max size
		if len(dudMessageHandles) > 10 {
			input.Entries, dudMessageHandles = dudMessageHandles[:10], dudMessageHandles[10:]
		} else {
			dudMessageHandles = nil
		}
		_, _ = s.sqs.ChangeMessageVisibilityBatch(ctx, &input)
	}

	return pendingObjects, nil
}

func (s *sqsTargetReader) nackSQSMessage(ctx context.Context, msg sqstypes.Message) error {
	_, err := s.sqs.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          &s.conf.SQS.URL,
		ReceiptHandle:     msg.ReceiptHandle,
		VisibilityTimeout: s.conf.SQS.VisibilityTimeout,
	})
	return err
}

func (s *sqsTargetReader) ackSQSMessage(ctx context.Context, msg sqstypes.Message) error {
	_, err := s.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(s.conf.SQS.URL),
		ReceiptHandle: msg.ReceiptHandle,
	})
	return err
}

func isS3TestEvent(gObj *gabs.Container) bool {
	if gObj == nil {
		return false
	}
	event, ok := gObj.Path("Event").Data().(string)
	return ok && event == "s3:TestEvent"
}

//------------------------------------------------------------------------------

// AmazonS3 is a benthos reader.Type implementation that reads messages from an
// Amazon S3 bucket.
type awsS3Reader struct {
	conf s3iConfig

	objectScannerCtor codec.DeprecatedFallbackCodec
	keyReader         s3ObjectTargetReader

	awsConf aws.Config
	s3      *s3.Client
	sqs     *sqs.Client

	gracePeriod time.Duration

	objectMut sync.Mutex
	object    *s3PendingObject

	log *service.Logger
}

type s3PendingObject struct {
	target    *s3ObjectTarget
	obj       *s3.GetObjectOutput
	extracted int
	scanner   codec.DeprecatedFallbackStream
}

// NewAmazonS3 creates a new Amazon S3 bucket reader.Type.
func newAmazonS3Reader(conf s3iConfig, awsConf aws.Config, nm *service.Resources) (*awsS3Reader, error) {
	if conf.Bucket == "" && conf.SQS.URL == "" {
		return nil, errors.New("either a bucket or an sqs.url must be specified")
	}
	if conf.Prefix != "" && conf.SQS.URL != "" {
		return nil, errors.New("cannot specify both a prefix and sqs.url")
	}
	s := &awsS3Reader{
		conf:              conf,
		awsConf:           awsConf,
		log:               nm.Logger(),
		objectScannerCtor: conf.CodecCtor,
	}
	if conf.SQS.DelayPeriod != "" {
		var err error
		if s.gracePeriod, err = time.ParseDuration(conf.SQS.DelayPeriod); err != nil {
			return nil, fmt.Errorf("parsing grace period: %w", err)
		}
	}
	return s, nil
}

func (a *awsS3Reader) getTargetReader(ctx context.Context) (s3ObjectTargetReader, error) {
	if a.sqs != nil {
		return newSQSTargetReader(a.conf, a.log, a.s3, a.sqs), nil
	}
	return newStaticTargetReader(ctx, a.conf, a.s3)
}

// ConnectionTest attempts to test the connection configuration of this input
// without actually consuming data. The connection, if successful, is then
// closed.
func (a *awsS3Reader) ConnectionTest(ctx context.Context) service.ConnectionTestResults {
	s3Client := s3.NewFromConfig(a.awsConf, func(o *s3.Options) {
		o.UsePathStyle = a.conf.ForcePathStyleURLs
		if a.awsConf.BaseEndpoint != nil {
			o.BaseEndpoint = a.awsConf.BaseEndpoint
		}
	})

	// Test S3 bucket access if bucket is specified
	if a.conf.Bucket != "" {
		_, err := s3Client.HeadBucket(ctx, &s3.HeadBucketInput{
			Bucket: aws.String(a.conf.Bucket),
		})
		if err != nil {
			return service.ConnectionTestFailed(fmt.Errorf("accessing bucket %s: %w", a.conf.Bucket, err)).AsList()
		}
	}

	// Test SQS queue access if URL is specified
	if a.conf.SQS.URL != "" {
		sqsConf := a.awsConf.Copy()
		if a.conf.SQS.Endpoint != "" {
			sqsConf.BaseEndpoint = &a.conf.SQS.Endpoint
		}
		sqsClient := sqs.NewFromConfig(sqsConf)

		_, err := sqsClient.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl:       aws.String(a.conf.SQS.URL),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
		})
		if err != nil {
			return service.ConnectionTestFailed(fmt.Errorf("accessing SQS queue: %w", err)).AsList()
		}
	}

	return service.ConnectionTestSucceeded().AsList()
}

// Connect attempts to establish a connection to the target S3 bucket
// and any relevant queues used to traverse the objects (SQS, etc).
func (a *awsS3Reader) Connect(ctx context.Context) error {
	if a.s3 != nil {
		return nil
	}

	a.s3 = s3.NewFromConfig(a.awsConf, func(o *s3.Options) {
		o.UsePathStyle = a.conf.ForcePathStyleURLs

		// For S3-compatible services, set BaseEndpoint at the client level
		if a.awsConf.BaseEndpoint != nil {
			o.BaseEndpoint = a.awsConf.BaseEndpoint
		}
	})
	if a.conf.SQS.URL != "" {
		sqsConf := a.awsConf.Copy()
		if a.conf.SQS.Endpoint != "" {
			sqsConf.BaseEndpoint = &a.conf.SQS.Endpoint
		}
		a.sqs = sqs.NewFromConfig(sqsConf)
	}

	var err error
	if a.keyReader, err = a.getTargetReader(ctx); err != nil {
		a.s3 = nil
		a.sqs = nil
		return err
	}
	return nil
}

func s3MetaToBatch(p *s3PendingObject, parts service.MessageBatch) {
	for _, part := range parts {
		part.MetaSetMut("s3_key", p.target.key)
		part.MetaSetMut("s3_bucket", p.target.bucket)
		if p.obj.LastModified != nil {
			part.MetaSetMut("s3_last_modified", p.obj.LastModified.Format(time.RFC3339))
			part.MetaSetMut("s3_last_modified_unix", p.obj.LastModified.Unix())
		}
		if p.obj.ContentType != nil {
			part.MetaSetMut("s3_content_type", *p.obj.ContentType)
		}
		if p.obj.ContentEncoding != nil {
			part.MetaSetMut("s3_content_encoding", *p.obj.ContentEncoding)
		}
		if p.obj.VersionId != nil && *p.obj.VersionId != "null" {
			part.MetaSetMut("s3_version_id", *p.obj.VersionId)
		}
		for k, v := range p.obj.Metadata {
			part.MetaSetMut(k, v)
		}
	}
}

func (a *awsS3Reader) getObjectTarget(ctx context.Context) (*s3PendingObject, error) {
	if a.object != nil {
		return a.object, nil
	}

	target, err := a.keyReader.Pop(ctx)
	if err != nil {
		return nil, err
	}

	if a.gracePeriod > 0 && !target.notificationAt.IsZero() {
		waitFor := a.gracePeriod - time.Since(target.notificationAt)
		if waitFor > 0 && waitFor < a.gracePeriod {
			select {
			case <-time.After(waitFor):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	obj, err := a.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(target.bucket),
		Key:    aws.String(target.key),
	})
	if err != nil {
		_ = target.ackFn(ctx, err)
		return nil, err
	}

	object := &s3PendingObject{
		target: target,
		obj:    obj,
	}
	details := service.NewScannerSourceDetails()
	details.SetName(target.key)
	if object.scanner, err = a.objectScannerCtor.Create(obj.Body, target.ackFn, details); err != nil {
		// Warning: NEVER return io.EOF from a scanner constructor, as this will
		// falsely indicate that we've reached the end of our list of object
		// targets when running an SQS feed. So instead map the error and object
		// to nil so the reader retries, and we also ack the message because there
		// was nothing to read.
		if errors.Is(err, io.EOF) {
			err = nil
		}
		_ = target.ackFn(ctx, err)
		return nil, err
	}

	a.object = object
	return object, nil
}

// ReadBatch attempts to read a new message from the target S3 bucket.
func (a *awsS3Reader) ReadBatch(ctx context.Context) (msg service.MessageBatch, ackFn service.AckFunc, err error) {
	a.objectMut.Lock()
	defer a.objectMut.Unlock()
	if a.s3 == nil {
		return nil, nil, service.ErrNotConnected
	}

	defer func() {
		if errors.Is(err, io.EOF) {
			err = service.ErrEndOfInput
		}
	}()

	var object *s3PendingObject

	// getObjectTarget might return nil objects for empty files, so we can just skip and get the nex file in this case.
	for object == nil {
		if object, err = a.getObjectTarget(ctx); err != nil {
			return
		}
	}

	var resBatch service.MessageBatch
	var scnAckFn service.AckFunc

	for {
		if resBatch, scnAckFn, err = object.scanner.NextBatch(ctx); err == nil {
			object.extracted++
			break
		}
		a.object = nil
		if !errors.Is(err, io.EOF) {
			return
		}
		if err = object.scanner.Close(ctx); err != nil {
			a.log.Warnf("Failed to close bucket object scanner cleanly: %v", err)
		}
		if object.extracted == 0 {
			a.log.Debugf("Extracted zero messages from key %v", object.target.key)
		}
		object = nil
		for object == nil {
			if object, err = a.getObjectTarget(ctx); err != nil {
				return
			}
		}
	}

	s3MetaToBatch(object, resBatch)

	return resBatch, func(rctx context.Context, res error) error {
		return scnAckFn(rctx, res)
	}, nil
}

// CloseAsync begins cleaning up resources used by this reader asynchronously.
func (a *awsS3Reader) Close(ctx context.Context) (err error) {
	a.objectMut.Lock()
	defer a.objectMut.Unlock()

	if a.object != nil {
		err = a.object.scanner.Close(ctx)
		a.object = nil
	}
	// Close the target reader so its SQS visibility-timeout refresh goroutine (if
	// any) is stopped and pending notifications are released.
	if a.keyReader != nil {
		if cerr := a.keyReader.Close(ctx); cerr != nil && err == nil {
			err = cerr
		}
	}
	return
}
