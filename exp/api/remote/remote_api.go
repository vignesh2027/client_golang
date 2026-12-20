// Copyright 2024 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package remote implements bindings for Prometheus Remote APIs.
package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/client_golang/exp/internal/github.com/efficientgo/core/backoff"
)

// BackoffConfig configures exponential backoff with jitter for retry operations.
type BackoffConfig struct {
	Min        time.Duration `yaml:"min_period"`  // Start backoff at this level
	Max        time.Duration `yaml:"max_period"`  // Increase exponentially to this level
	MaxRetries int           `yaml:"max_retries"` // Give up after this many; zero means infinite retries
}

// API is a client for Prometheus Remote Protocols.
// NOTE(bwplotka): Only https://prometheus.io/docs/specs/remote_write_spec_2_0/ is currently implemented,
// read protocols to be implemented if there will be a demand.
type API struct {
	baseURL *url.URL

	opts    apiOpts
	bufPool sync.Pool
}

// APIOption represents a remote API option.
type APIOption func(o *apiOpts) error

// RetryCallback is called each time Write() retries a request.
// err is the error that caused the retry.
type RetryCallback func(err error)

// TODO(bwplotka): Add "too old sample" handling one day.
type apiOpts struct {
	logger           *slog.Logger
	client           *http.Client
	backoffConfig    BackoffConfig
	compression      Compression
	path             string
	retryOnRateLimit bool
}

var defaultAPIOpts = &apiOpts{
	backoffConfig: BackoffConfig{
		Min:        1 * time.Second,
		Max:        10 * time.Second,
		MaxRetries: 10,
	},
	client:           http.DefaultClient,
	retryOnRateLimit: true,
	compression:      SnappyBlockCompression,
	path:             "api/v1/write",
}

// WithAPILogger returns APIOption that allows providing slog logger.
// By default, nothing is logged.
func WithAPILogger(logger *slog.Logger) APIOption {
	return func(o *apiOpts) error {
		o.logger = logger
		return nil
	}
}

// WithAPIHTTPClient returns APIOption that allows providing http client.
func WithAPIHTTPClient(client *http.Client) APIOption {
	return func(o *apiOpts) error {
		o.client = client
		return nil
	}
}

// WithAPIPath returns APIOption that allows providing path to send remote write requests to.
func WithAPIPath(path string) APIOption {
	return func(o *apiOpts) error {
		o.path = path
		return nil
	}
}

// WithAPINoRetryOnRateLimit returns APIOption that disables retrying on rate limit status code.
func WithAPINoRetryOnRateLimit() APIOption {
	return func(o *apiOpts) error {
		o.retryOnRateLimit = false
		return nil
	}
}

// WithAPIBackoff returns APIOption that allows configuring backoff.
// By default, exponential backoff with jitter is used (see defaultAPIOpts).
func WithAPIBackoff(cfg BackoffConfig) APIOption {
	return func(o *apiOpts) error {
		o.backoffConfig = cfg
		return nil
	}
}

type nopSlogHandler struct{}

func (n nopSlogHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (n nopSlogHandler) Handle(context.Context, slog.Record) error { return nil }
func (n nopSlogHandler) WithAttrs([]slog.Attr) slog.Handler        { return n }
func (n nopSlogHandler) WithGroup(string) slog.Handler             { return n }

// NewAPI returns a new API for the clients of Remote Write Protocol.
func NewAPI(baseURL string, opts ...APIOption) (*API, error) {
	parsedURL, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid base URL: %w", err)
	}

	o := *defaultAPIOpts
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			return nil, err
		}
	}

	if o.logger == nil {
		o.logger = slog.New(nopSlogHandler{})
	}

	parsedURL.Path = path.Join(parsedURL.Path, o.path)

	api := &API{
		opts:    o,
		baseURL: parsedURL,
		bufPool: sync.Pool{
			New: func() any {
				b := make([]byte, 0, 1024*16) // Initial capacity of 16KB.
				return &b
			},
		},
	}
	return api, nil
}

type retryableError struct {
	error
	retryAfter time.Duration
	// statusCode is the HTTP status code of the failed attempt, or zero
	// when no response was received (e.g. a network error).
	statusCode int
}

func (r retryableError) RetryAfter() time.Duration {
	return r.retryAfter
}

// WriteOption represents an option for Write method.
type WriteOption func(o *writeOpts)

type writeOpts struct {
	retryCallback RetryCallback
	retryHook     RetryHook
	refresh       func(retry int) (msg any, err error)
}

// ErrNothingToSend can be returned by the function given to WithWriteRefresh to
// stop Write early because there is nothing left worth sending. Write then
// returns the statistics accumulated so far and a nil error.
//
// A nil error does not mean the data was accepted: the attempt before the refresh
// failed, and nothing newer was sent. Callers that need to tell the two cases apart
// should look at the returned stats, where WriteResponseStats.NoDataWritten is true
// when the Receiver accepted nothing, or keep their own flag set in the function
// that returns ErrNothingToSend.
var ErrNothingToSend = errors.New("nothing to send")

// RetryHook is called by Write each time a failed request is about to be retried.
// See WithWriteRetryHook.
type RetryHook func(info RetryInfo)

// RetryInfo describes a failed request that Write is about to retry. It is passed
// to the function given to WithWriteRetryHook.
type RetryInfo struct {
	// Retry is the number of the retry that is about to happen: 1 for the first
	// retry, 2 for the second and so on. It counts retries, not requests: the
	// request that just failed was request number Retry, as counted by
	// WriteResponseStats.Attempts. It is the value the next request carries in its
	// Retry-Attempt header.
	Retry int
	// Err is the error of the failed attempt, the same one RetryCallback gets.
	Err error
	// StatusCode is the HTTP status code of the failed attempt. It is zero when
	// no response was received, e.g. on a network error.
	StatusCode int
	// RetryAfter is the delay requested by the server in the Retry-After header,
	// or zero if there was none or it could not be used.
	RetryAfter time.Duration
	// Delay is the total time Write will wait before the next attempt: the
	// jittered exponential backoff plus RetryAfter.
	Delay time.Duration
}

// WithWriteRetryCallback sets a retry callback for this Write request.
// The callback is invoked each time the request is retried.
func WithWriteRetryCallback(callback RetryCallback) WriteOption {
	return func(o *writeOpts) {
		o.retryCallback = callback
	}
}

// WithWriteRetryHook sets a hook that is invoked each time this Write request is
// about to be retried, right before Write waits. Unlike WithWriteRetryCallback it
// receives the HTTP status code, the Retry-After value and the delay Write will
// actually wait. Both the callback and the hook are invoked when both are set.
//
// The hook runs on the goroutine that called Write, before the backoff wait. The
// retry is delayed until it returns and Write does not notice a canceled context
// while it runs, so the hook should not block.
func WithWriteRetryHook(hook RetryHook) WriteOption {
	return func(o *writeOpts) {
		o.retryHook = hook
	}
}

// WithWriteRefresh sets a function that is called before every retry, after the
// backoff wait and before the request is sent again, so the caller can rebuild the
// message. For example, a sender that drops samples older than a limit can
// filter its batch again instead of resending stale data.
//
// retry is the number of the retry that is about to happen: 1 for the first
// retry, so it is one less than the number of the request about to be sent. The
// function is never called before the first request, which uses the msg given to
// Write. The returned message is encoded and compressed like the one
// given to Write, so it must be of a type Write accepts for the same
// WriteMessageType and WriteMode.
//
// If the function returns ErrNothingToSend (possibly wrapped), Write stops and
// returns the statistics accumulated so far with a nil error, see ErrNothingToSend
// for what that means for the caller. Any other error stops Write and is returned
// wrapped, together with the statistics so far. In both cases the sizes in the
// statistics describe the last request that was sent, and Attempts does not count
// the request that was never made.
//
// The function is called on the goroutine that called Write.
func WithWriteRefresh(refresh func(retry int) (msg any, err error)) WriteOption {
	return func(o *writeOpts) {
		o.refresh = refresh
	}
}

type vtProtoEnabled interface {
	SizeVT() int
	MarshalToSizedBufferVT(dAtA []byte) (int, error)
}

type gogoProtoEnabled interface {
	Size() (n int)
	MarshalToSizedBuffer(dAtA []byte) (n int, err error)
}

// Write writes given, non-empty, protobuf message to a remote storage.
//
// Depending on serialization methods,
//   - https://github.com/planetscale/vtprotobuf methods will be used if your msg
//     supports those (e.g. SizeVT() and MarshalToSizedBufferVT(...)), for efficiency
//   - Otherwise https://github.com/gogo/protobuf methods (e.g. Size() and MarshalToSizedBuffer(...))
//     will be used
//   - If neither is supported, it will marshaled using generic google.golang.org/protobuf methods and
//     error out on unknown scheme.
func (r *API) Write(ctx context.Context, msgType WriteMessageType, mode WriteMode, msg any, opts ...WriteOption) (_ WriteResponseStats, err error) {
	// Parse write options.
	var writeOpts writeOpts
	for _, opt := range opts {
		opt(&writeOpts)
	}

	if err := msgType.Validate(); err != nil {
		return WriteResponseStats{}, err
	}
	if err := mode.Validate(msgType); err != nil {
		return WriteResponseStats{}, err
	}

	comprBuf := r.bufPool.Get().(*[]byte)
	// The payload of the previous request is not reused after a refresh, because the
	// HTTP transport may still read a request body after Do returned, e.g. when the
	// server answers before the whole body is sent. That only holds for the request
	// before, so at most retiredBuffers old buffers are kept, which bounds the memory
	// of a Write that retries for long. They go back to the pool when Write returns.
	var retired []*[]byte
	defer func() {
		r.bufPool.Put(comprBuf)
		for _, b := range retired {
			r.bufPool.Put(b)
		}
	}()

	payload, payloadBytes, err := r.encodePayload(msg, comprBuf)
	if err != nil {
		return WriteResponseStats{}, err
	}

	// Since we retry writes we need to track the total amount of accepted data
	// across the various attempts.
	accumulatedStats := WriteResponseStats{}

	b := backoff.New(ctx, backoff.Config{
		Min:        r.opts.backoffConfig.Min,
		Max:        r.opts.backoffConfig.Max,
		MaxRetries: r.opts.backoffConfig.MaxRetries,
	})
	for {
		rs, err := r.attemptWrite(ctx, r.opts.compression, msgType, mode, payload, b.NumRetries())
		rs.Attempts = 1
		rs.PayloadBytes = payloadBytes
		rs.CompressedPayloadBytes = len(payload)
		accumulatedStats.Add(rs)
		if err == nil {
			// Check the case mentioned in PRW 2.0.
			// https://prometheus.io/docs/specs/remote_write_spec_2_0/#required-written-response-headers.
			// Asynchronous receivers returning 202 Accepted may omit written response headers.
			if msgType == WriteV2MessageType && !accumulatedStats.Async && !accumulatedStats.confirmed && accumulatedStats.NoDataWritten() {
				// TODO(bwplotka): Allow users to disable this check or provide their stats for us to know if it's empty.
				return accumulatedStats, fmt.Errorf("sent v2 request; "+
					"got 2xx, but PRW 2.0 response header statistics indicate %v samples, %v histograms "+
					"and %v exemplars were accepted; assuming failure e.g. the target only supports "+
					"PRW 1.0 prometheus.WriteRequest, but does not check the Content-Type header correctly",
					accumulatedStats.Samples, accumulatedStats.Histograms, accumulatedStats.Exemplars,
				)
			}
			// Success!
			if b.NumRetries() > 0 {
				r.opts.logger.Debug("successfully sent remote write request after retries", "retries", b.NumRetries())
			}
			return accumulatedStats, nil
		}

		var retryableErr retryableError
		if !errors.As(err, &retryableErr) {
			return accumulatedStats, err
		}

		if !b.Ongoing() {
			// Ongoing is also false when ctx is canceled. Only log when the
			// retry limit is what stopped us.
			if ctx.Err() == nil {
				r.opts.logger.Error("remote write request failed; retries exhausted", "err", err, "retries", b.NumRetries())
			}
			return accumulatedStats, err
		}

		backoffDelay := addDurations(b.NextDelay(), retryableErr.RetryAfter())

		// Invoke retry callback if provided.
		if writeOpts.retryCallback != nil {
			writeOpts.retryCallback(retryableErr.error)
		}
		if writeOpts.retryHook != nil {
			writeOpts.retryHook(RetryInfo{
				Retry:      b.NumRetries(),
				Err:        retryableErr.error,
				StatusCode: retryableErr.statusCode,
				RetryAfter: retryableErr.retryAfter,
				Delay:      backoffDelay,
			})
		}

		r.opts.logger.Error("failed to send remote write request; retrying after backoff", "err", err, "backoff", backoffDelay, "retries", b.NumRetries())
		select {
		case <-ctx.Done():
			return accumulatedStats, ctx.Err()
		case <-time.After(backoffDelay):
			// Retry.
		}

		if writeOpts.refresh == nil {
			continue
		}
		newMsg, err := writeOpts.refresh(b.NumRetries())
		if err != nil {
			if errors.Is(err, ErrNothingToSend) {
				r.opts.logger.Debug("nothing left to send after refresh; stopping remote write retries", "retries", b.NumRetries())
				return accumulatedStats, nil
			}
			return accumulatedStats, fmt.Errorf("refreshing request before retry %d: %w", b.NumRetries(), err)
		}
		retired = append(retired, comprBuf)
		if len(retired) > retiredBuffers {
			r.bufPool.Put(retired[0])
			retired = append(retired[:0], retired[1:]...)
		}
		comprBuf = r.bufPool.Get().(*[]byte)
		if payload, payloadBytes, err = r.encodePayload(newMsg, comprBuf); err != nil {
			return accumulatedStats, err
		}
	}
}

// retiredBuffers is how many buffers of earlier requests Write keeps out of the
// pool while it retries with WithWriteRefresh.
const retiredBuffers = 2

// encodePayload encodes msg and compresses the result into comprBuf. It returns
// the compressed payload, which is backed by comprBuf, and the encoded size before
// compression.
func (r *API) encodePayload(msg any, comprBuf *[]byte) (payload []byte, encodedBytes int, _ error) {
	buf := r.bufPool.Get().(*[]byte)
	defer r.bufPool.Put(buf)

	if err := encodeMessage(buf, msg); err != nil {
		return nil, 0, err
	}
	payload, err := compressPayload(comprBuf, r.opts.compression, *buf)
	if err != nil {
		return nil, 0, fmt.Errorf("compressing %w", err)
	}
	return payload, len(*buf), nil
}

// encodeMessage encodes msg into buf, using the most efficient method msg supports.
func encodeMessage(buf *[]byte, msg any) (err error) {
	switch m := msg.(type) {
	case vtProtoEnabled:
		// Use optimized vtprotobuf if supported.
		size := m.SizeVT()
		if cap(*buf) < size {
			*buf = make([]byte, size)
		} else {
			*buf = (*buf)[:size]
		}

		if _, err := m.MarshalToSizedBufferVT(*buf); err != nil {
			return fmt.Errorf("encoding request %w", err)
		}
	case gogoProtoEnabled:
		// Gogo proto if supported.
		size := m.Size()
		if cap(*buf) < size {
			*buf = make([]byte, size)
		} else {
			*buf = (*buf)[:size]
		}

		if _, err := m.MarshalToSizedBuffer(*buf); err != nil {
			return fmt.Errorf("encoding request %w", err)
		}
	case proto.Message:
		// Generic proto.
		*buf, err = (proto.MarshalOptions{}).MarshalAppend((*buf)[:0], m)
		if err != nil {
			return fmt.Errorf("encoding request %w", err)
		}
	default:
		return fmt.Errorf("unknown message type %T", m)
	}
	return nil
}

func compressPayload(tmpbuf *[]byte, enc Compression, inp []byte) (compressed []byte, _ error) {
	switch enc {
	case SnappyBlockCompression:
		if cap(*tmpbuf) < snappy.MaxEncodedLen(len(inp)) {
			*tmpbuf = make([]byte, snappy.MaxEncodedLen(len(inp)))
		} else {
			*tmpbuf = (*tmpbuf)[:snappy.MaxEncodedLen(len(inp))]
		}

		compressed = snappy.Encode(*tmpbuf, inp)
		return compressed, nil
	default:
		return compressed, fmt.Errorf("unknown compression scheme [%v]", enc)
	}
}

func (r *API) attemptWrite(ctx context.Context, compr Compression, msgType WriteMessageType, mode WriteMode, payload []byte, attempt int) (WriteResponseStats, error) {
	req, err := http.NewRequest(http.MethodPost, r.baseURL.String(), bytes.NewReader(payload))
	if err != nil {
		// Errors from NewRequest are from unparsable URLs, so are not
		// recoverable.
		return WriteResponseStats{}, err
	}

	req.Header.Add("Content-Encoding", string(compr))
	req.Header.Set("Content-Type", ContentTypeHeader(msgType, mode))
	if msgType == WriteV1MessageType {
		// Compatibility mode for 1.0.
		req.Header.Set(versionHeader, version1HeaderValue)
	} else {
		req.Header.Set(versionHeader, version20HeaderValue)
	}

	if attempt > 0 {
		req.Header.Set("Retry-Attempt", strconv.Itoa(attempt))
	}

	resp, err := r.opts.client.Do(req.WithContext(ctx))
	if err != nil {
		// Errors from Client.Do are likely network errors, so recoverable.
		return WriteResponseStats{}, retryableError{error: err}
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return WriteResponseStats{}, fmt.Errorf("reading response body: %w", err)
	}

	rs := WriteResponseStats{}
	if msgType == WriteV2MessageType {
		rs, err = parseWriteResponseStats(resp)
		if err != nil {
			r.opts.logger.Warn("parsing rw write statistics failed; partial or no stats", "err", err)
		}
	}

	if resp.StatusCode/100 == 2 {
		return rs, nil
	}

	err = fmt.Errorf("server returned HTTP status %s: %s", resp.Status, body)
	if resp.StatusCode/100 == 5 ||
		(r.opts.retryOnRateLimit && resp.StatusCode == http.StatusTooManyRequests) {
		return rs, retryableError{error: err, retryAfter: retryAfterDuration(resp.Header.Get("Retry-After")), statusCode: resp.StatusCode}
	}
	return rs, err
}

// addDurations returns the sum of two non-negative durations, or the largest duration
// if the sum does not fit. A Retry-After that is close to the largest duration must
// not overflow to a negative delay when the backoff is added to it.
func addDurations(a, b time.Duration) time.Duration {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// retryAfterDuration returns the duration for the Retry-After header. In case of any errors, it
// returns 0 as if the header was never supplied. A date in the past, a negative number of
// seconds and a number of seconds that does not fit in a duration also give 0, so the value
// never shortens the backoff.
func retryAfterDuration(t string) time.Duration {
	parsedDuration, err := time.Parse(http.TimeFormat, t)
	if err == nil {
		// A date in the past means there is nothing to wait for.
		return max(time.Until(parsedDuration), 0)
	}
	// The duration can be in seconds, a non-negative number that must not overflow when
	// converted to a duration.
	d, err := strconv.ParseUint(t, 10, 64)
	if err != nil || d > math.MaxInt64/uint64(time.Second) {
		return 0
	}
	return time.Duration(d) * time.Second
}

// writeStorage represents the storage for RemoteWriteHandler.
// This interface is intentionally private due its experimental state.
type writeStorage interface {
	// Store stores remote write metrics encoded in the given WriteMessageType and WriteMode.
	// Provided http.Request contains the encoded bytes in the req.Body with all the HTTP information,
	// except "Content-Type" header which is provided in separate, validated msgType and mode arguments.
	//
	// Other headers might be trimmed, depending on the configured middlewares
	// e.g. a default SnappyDecodeMiddleware trims "Content-Encoding" and ensures that
	// encoded body bytes are already decompressed.
	Store(req *http.Request, msgType WriteMessageType, mode WriteMode) (_ *WriteResponse, _ error)
}

type writeHandler struct {
	store                writeStorage
	acceptedMessageTypes MessageTypes
	opts                 writeHandlerOpts
}

type writeHandlerOpts struct {
	logger        *slog.Logger
	middlewares   []func(http.Handler) http.Handler
	acceptedModes WriteModes
}

// WriteHandlerOption represents an option for the write handler.
type WriteHandlerOption func(o *writeHandlerOpts)

// WithWriteHandlerLogger returns WriteHandlerOption that allows providing slog logger.
// By default, nothing is logged.
func WithWriteHandlerLogger(logger *slog.Logger) WriteHandlerOption {
	return func(o *writeHandlerOpts) {
		o.logger = logger
	}
}

// WithWriteHandlerAcceptedModes returns WriteHandlerOption that restricts which Remote-Write 2.0
// modes are accepted for WriteV2MessageType requests. By default, AllWriteModes are accepted.
func WithWriteHandlerAcceptedModes(modes WriteModes) WriteHandlerOption {
	return func(o *writeHandlerOpts) {
		o.acceptedModes = modes
	}
}

// WithWriteHandlerMiddlewares returns WriteHandlerOption that allows providing middlewares.
// Multiple middlewares can be provided and will be applied in the order they are passed.
// This option replaces the default middlewares (SnappyDecodeMiddleware), so if
// you want to have handler that works with the default Remote Write 2.0 protocol,
// SnappyDecodeMiddleware (or any other decompression middleware) needs to be added explicitly.
func WithWriteHandlerMiddlewares(middlewares ...func(http.Handler) http.Handler) WriteHandlerOption {
	return func(o *writeHandlerOpts) {
		o.middlewares = middlewares
	}
}

// maxDecodedSize limits the maximum allowed bytes of decompressed snappy payloads.
// This protects against maliciously crafted payloads that could cause excessive memory
// allocation and potentially lead to out-of-memory (OOM) conditions.
// All usual payloads should be much smaller than this limit and pass without any problems.
const maxDecodedSize = 32 * 1024 * 1024

// parseContentEncodings parses RFC 9110 Section 8.4 Content-Encoding header
// values into individual content-coding tokens, trimming optional whitespace
// and ignoring empty list elements per RFC 9110 Section 5.6.1.2.
func parseContentEncodings(values []string) []string {
	var encodings []string
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if enc := strings.Trim(part, " \t"); enc != "" {
				encodings = append(encodings, enc)
			}
		}
	}
	return encodings
}

// SnappyDecodeMiddleware returns a middleware that checks if the request body is snappy-encoded and decompresses it.
// If the request body is not snappy-encoded, it returns an error.
// Used by default in NewWriteHandler.
func SnappyDecodeMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			encodings := parseContentEncodings(r.Header.Values("Content-Encoding"))
			if len(encodings) > 1 || (len(encodings) == 1 && !strings.EqualFold(encodings[0], string(SnappyBlockCompression))) {
				err := fmt.Errorf("%v encoding (compression) is not accepted by this server; only %v is acceptable", strings.Join(encodings, ", "), SnappyBlockCompression)
				logger.Error("Error decoding remote write request", "err", err)
				w.Header().Set("Accept-Encoding", string(SnappyBlockCompression))
				http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
				return
			}

			bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxDecodedSize+1))
			if err != nil {
				logger.Error("Error reading request body", "err", err)
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if int64(len(bodyBytes)) > maxDecodedSize {
				logger.Error("Request body exceeds the limit", "limitBytes", maxDecodedSize)
				http.Error(w, fmt.Sprintf("request body exceeds the %v bytes limit", maxDecodedSize), http.StatusRequestEntityTooLarge)
				return
			}

			decodedSize, err := snappy.DecodedLen(bodyBytes)
			if err != nil {
				logger.Error("Error snappy decoding request body length", "err", err)
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if decodedSize > maxDecodedSize {
				logger.Error("Snappy decoded size exceeds the limit", "sizeBytes", decodedSize, "limitBytes", maxDecodedSize)
				http.Error(w, fmt.Sprintf("decoded size exceeds the %v bytes limit", maxDecodedSize), http.StatusBadRequest)
				return
			}

			decompressed, err := snappy.Decode(nil, bodyBytes)
			if err != nil {
				logger.Error("Error snappy decoding remote write request", "err", err)
				http.Error(w, fmt.Sprintf("failed to decompress snappy request body: %v", err), http.StatusBadRequest)
				return
			}

			// Replace the body with decompressed data and remove Content-Encoding header.
			r.Body = io.NopCloser(bytes.NewReader(decompressed))
			r.Header.Del("Content-Encoding")
			next.ServeHTTP(w, r)
		})
	}
}

// NewWriteHandler returns an HTTP handler that can receive the Remote Write 1.0 or Remote Write 2.0
// (https://prometheus.io/docs/specs/remote_write_spec_2_0/) protocol.
func NewWriteHandler(store writeStorage, acceptedMessageTypes MessageTypes, opts ...WriteHandlerOption) http.Handler {
	o := writeHandlerOpts{
		logger:        slog.New(nopSlogHandler{}),
		middlewares:   []func(http.Handler) http.Handler{SnappyDecodeMiddleware(slog.New(nopSlogHandler{}))},
		acceptedModes: AllWriteModes,
	}
	for _, opt := range opts {
		opt(&o)
	}

	h := &writeHandler{
		opts:                 o,
		store:                store,
		acceptedMessageTypes: acceptedMessageTypes,
	}

	// Apply all middlewares in order
	var handler http.Handler = h
	for i := len(o.middlewares) - 1; i >= 0; i-- {
		handler = o.middlewares[i](handler)
	}
	return handler
}

// ParseProtoMsg parses the content-type header and returns the proto message type.
//
// The expected content-type will be of the form,
//   - `application/x-protobuf;proto=io.prometheus.write.v2.Request` (optionally with `;mode=<mode>`) which will be treated as RW2.0 request,
//   - `application/x-protobuf;proto=prometheus.WriteRequest` which will be treated as RW1.0 request,
//   - `application/x-protobuf` which will be treated as RW1.0 request.
//
// If the content-type is not of the above forms, it will return an error.
func ParseProtoMsg(contentType string) (WriteMessageType, error) {
	msgType, _, err := ParseContentType(contentType)
	return msgType, err
}

// ParseContentType parses the Content-Type header and returns the validated WriteMessageType and WriteMode.
//
// See https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/#content-type.
func ParseContentType(contentType string) (WriteMessageType, WriteMode, error) {
	mediaType, params, err := mime.ParseMediaType(contentType)
	if mediaType != appProtoContentType {
		return "", WriteModeNone, fmt.Errorf("expected %v as the first (media) part, got %v content-type", appProtoContentType, contentType)
	}
	if err != nil {
		return "", WriteModeNone, fmt.Errorf("as per https://www.rfc-editor.org/rfc/rfc9110#parameter expected valid media parameters in %v content-type: %w", contentType, err)
	}

	var (
		msgType = WriteV1MessageType
		rawMode WriteMode
		hasMode bool
	)
	// Parse potential https://www.rfc-editor.org/rfc/rfc9110#parameter.
	for key, val := range params {
		switch key {
		case "proto":
			msgType = WriteMessageType(val)
			if err := msgType.Validate(); err != nil {
				return "", WriteModeNone, fmt.Errorf("got %v content type; %w", contentType, err)
			}
		case "mode":
			hasMode = true
			rawMode = WriteMode(val)
			if rawMode == WriteModeNone {
				return "", WriteModeNone, fmt.Errorf("empty mode parameter in %v content-type", contentType)
			}
		default:
			return "", WriteModeNone, fmt.Errorf("unexpected parameter %q in %v content-type", key, contentType)
		}
	}

	if hasMode {
		if err := rawMode.Validate(msgType); err != nil {
			return "", WriteModeNone, fmt.Errorf("got %v content type; %w", contentType, err)
		}
	}
	return msgType, rawMode.Normalize(), nil
}

// acceptHeaderValue returns the RFC 7694 Accept response header value listing all supported Content-Type values.
func (h *writeHandler) acceptHeaderValue() string {
	var accepted []string
	if h.acceptedMessageTypes.Contains(WriteV1MessageType) {
		accepted = append(accepted, appProtoContentType, appProtoContentType+";proto="+string(WriteV1MessageType))
	}
	if h.acceptedMessageTypes.Contains(WriteV2MessageType) {
		for _, mode := range h.opts.acceptedModes {
			switch mode.Normalize() {
			case WriteModeNone:
				base := ContentTypeHeader(WriteV2MessageType, WriteModeNone)
				accepted = append(accepted, base, base+";mode="+writeModeNoneParam)
			case WriteModeStateless, WriteModeStatelessST:
				accepted = append(accepted, ContentTypeHeader(WriteV2MessageType, mode.Normalize()))
			}
		}
	}
	return strings.Join(accepted, ", ")
}

func (h *writeHandler) writeUnsupportedMediaType(w http.ResponseWriter, err error) {
	if accept := h.acceptHeaderValue(); accept != "" {
		w.Header().Set("Accept", accept)
	}
	http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
}

func (h *writeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = appProtoContentType
	}

	msgType, mode, err := ParseContentType(contentType)
	if err != nil {
		h.opts.logger.Error("Error decoding remote write request", "err", err)
		h.writeUnsupportedMediaType(w, err)
		return
	}

	if !h.acceptedMessageTypes.Contains(msgType) {
		err := fmt.Errorf("%v protobuf message is not accepted by this server; only accepts %v", msgType, h.acceptedMessageTypes.String())
		h.opts.logger.Error("Unaccepted message type", "msgType", msgType, "err", err)
		h.writeUnsupportedMediaType(w, err)
		return
	}

	if msgType == WriteV2MessageType && !h.opts.acceptedModes.Contains(mode) {
		err := fmt.Errorf("mode %q is not accepted by this server; only accepts %v", mode.String(), h.opts.acceptedModes.String())
		h.opts.logger.Error("Unaccepted remote write mode", "mode", mode.String(), "err", err)
		h.writeUnsupportedMediaType(w, err)
		return
	}

	writeResponse, storeErr := h.store.Store(r, msgType, mode)
	if writeResponse == nil {
		// User could forget to return write response; in this case we assume 0 samples
		// were written.
		writeResponse = NewWriteResponse()
	}

	// Set any necessary response headers.
	writeResponse.writeHeaders(msgType, w)

	if storeErr != nil {
		// A storage error must never be reported as success, otherwise the
		// sender drops the data. NewWriteResponse defaults to 204, so any
		// non-error status is replaced.
		if writeResponse.statusCode < 400 {
			writeResponse.SetStatusCode(http.StatusInternalServerError)
		}
		if writeResponse.statusCode/100 == 5 { // 5xx
			h.opts.logger.Error("Error while storing the remote write request", "err", storeErr)
		}
		http.Error(w, storeErr.Error(), writeResponse.statusCode)
		return
	}
	if writeResponse.statusCode == 0 {
		writeResponse.SetStatusCode(http.StatusNoContent)
	}
	w.WriteHeader(writeResponse.statusCode)
}
