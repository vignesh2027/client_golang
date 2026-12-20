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

package remote

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	writev2 "github.com/prometheus/client_golang/exp/api/remote/genproto/v2"
)

func TestAddDurations(t *testing.T) {
	tc := []struct {
		name     string
		a, b     time.Duration
		expected time.Duration
	}{
		{name: "small values", a: time.Second, b: 2 * time.Second, expected: 3 * time.Second},
		{name: "zero Retry-After", a: time.Second, expected: time.Second},
		{name: "one second and the largest Retry-After that is parsed would overflow", a: time.Second, b: 9223372036 * time.Second, expected: math.MaxInt64},
		{name: "Retry-After that leaves room for the backoff", a: time.Second, b: 9223372035 * time.Second, expected: 9223372036 * time.Second},
		{name: "sum would overflow", a: 10 * time.Second, b: math.MaxInt64 - time.Second, expected: math.MaxInt64},
		{name: "largest duration", a: time.Second, b: math.MaxInt64, expected: math.MaxInt64},
	}
	for _, c := range tc {
		if got := addDurations(c.a, c.b); got != c.expected {
			t.Fatalf("%s: expected %v, got %v", c.name, c.expected, got)
		}
	}
}

func TestRetryAfterDuration(t *testing.T) {
	// The bubble clock starts at a fixed time, so a date can be an exact distance away.
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		tc := []struct {
			name     string
			tInput   string
			expected time.Duration
		}{
			{
				name:     "seconds",
				tInput:   "120",
				expected: 120 * time.Second,
			},
			{
				name:     "negative seconds",
				tInput:   "-30",
				expected: 0,
			},
			{
				name:     "negative seconds that would overflow",
				tInput:   "-10000000000",
				expected: 0,
			},
			{
				name:     "seconds that would overflow",
				tInput:   "10000000000",
				expected: 0,
			},
			{
				name:     "largest seconds that fit",
				tInput:   "9223372036",
				expected: 9223372036 * time.Second,
			},
			{
				name:     "date in the future",
				tInput:   now.Add(90 * time.Second).UTC().Format(http.TimeFormat),
				expected: 90 * time.Second,
			},
			{
				name:     "date in the past",
				tInput:   now.Add(-time.Hour).UTC().Format(http.TimeFormat),
				expected: 0,
			},
			{
				name:     "date-time default",
				tInput:   time.RFC1123, // Expected layout is http.TimeFormat, hence an error.
				expected: 0,
			},
			{
				name:     "retry-after not provided",
				tInput:   "", // Expected layout is http.TimeFormat, hence an error.
				expected: 0,
			},
		}
		for _, c := range tc {
			if got := retryAfterDuration(c.tInput); got != c.expected {
				t.Fatalf("%s: expected %v, got %v", c.name, c.expected, got)
			}
		}
	})
}

type storeFunc func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error)

func (f storeFunc) Store(r *http.Request, msgType WriteMessageType, mode WriteMode) (*WriteResponse, error) {
	return f(r, msgType, mode)
}

func TestWriteHandler_StatsHeaders(t *testing.T) {
	tLogger := slog.Default()

	for _, tc := range []struct {
		name            string
		msgType         WriteMessageType
		store           storeFunc
		expectedHeaders map[string]string
	}{
		{
			name:    "v1 unconfirmed does not add stats headers",
			msgType: WriteV1MessageType,
			store: func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
				return NewWriteResponse(), nil
			},
			expectedHeaders: nil,
		},
		{
			name:    "v1 confirmed adds stats headers",
			msgType: WriteV1MessageType,
			store: func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
				resp := NewWriteResponse()
				resp.Add(WriteResponseStats{Samples: 42, Histograms: 10, Exemplars: 5})
				return resp, nil
			},
			expectedHeaders: map[string]string{
				writtenSamplesHeader:    "42",
				writtenHistogramsHeader: "10",
				writtenExemplarsHeader:  "5",
			},
		},
		{
			name:    "v2 unconfirmed adds stats headers with zeroes",
			msgType: WriteV2MessageType,
			store: func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
				return NewWriteResponse(), nil
			},
			expectedHeaders: map[string]string{
				writtenSamplesHeader:    "0",
				writtenHistogramsHeader: "0",
				writtenExemplarsHeader:  "0",
			},
		},
		{
			name:    "v2 confirmed adds stats headers",
			msgType: WriteV2MessageType,
			store: func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
				resp := NewWriteResponse()
				resp.Add(WriteResponseStats{Samples: 42, Histograms: 10, Exemplars: 5})
				return resp, nil
			},
			expectedHeaders: map[string]string{
				writtenSamplesHeader:    "42",
				writtenHistogramsHeader: "10",
				writtenExemplarsHeader:  "5",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewWriteHandler(tc.store, MessageTypes{WriteV2MessageType, WriteV1MessageType}, WithWriteHandlerLogger(tLogger))

			body := "test"
			bodyBytes := snappy.Encode(nil, []byte(body))
			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(bodyBytes))
			req.Header.Set("Content-Type", ContentTypeHeader(tc.msgType, WriteModeNone))
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("expected status code 204, got %d with body %s", rec.Code, rec.Body.String())
			}

			if tc.expectedHeaders == nil {
				if got := rec.Header().Get(writtenSamplesHeader); got != "" {
					t.Fatalf("expected no written samples header, got %q", got)
				}
				if got := rec.Header().Get(writtenHistogramsHeader); got != "" {
					t.Fatalf("expected no written histograms header, got %q", got)
				}
				if got := rec.Header().Get(writtenExemplarsHeader); got != "" {
					t.Fatalf("expected no written exemplars header, got %q", got)
				}
			} else {
				for hdr, want := range tc.expectedHeaders {
					if got := rec.Header().Get(hdr); got != want {
						t.Fatalf("expected header %s = %q, got %q", hdr, want, got)
					}
				}
			}
		})
	}
}

func TestWriteHandler_StatusCode(t *testing.T) {
	withCode := func(code int) *WriteResponse {
		w := NewWriteResponse()
		w.SetStatusCode(code)
		return w
	}
	storeErr := errors.New("storage error")

	for _, tc := range []struct {
		name     string
		resp     *WriteResponse
		err      error
		expected int
	}{
		{name: "success with default response", resp: NewWriteResponse(), expected: http.StatusNoContent},
		{name: "success with nil response", resp: nil, expected: http.StatusNoContent},
		{name: "success with zero value response", resp: &WriteResponse{}, expected: http.StatusNoContent},
		{name: "success with explicit status", resp: withCode(http.StatusOK), expected: http.StatusOK},
		{name: "error with default response", resp: NewWriteResponse(), err: storeErr, expected: http.StatusInternalServerError},
		{name: "error with nil response", resp: nil, err: storeErr, expected: http.StatusInternalServerError},
		{name: "error with zero value response", resp: &WriteResponse{}, err: storeErr, expected: http.StatusInternalServerError},
		{name: "error with explicit 2xx status", resp: withCode(http.StatusOK), err: storeErr, expected: http.StatusInternalServerError},
		{name: "error with explicit 4xx status", resp: withCode(http.StatusBadRequest), err: storeErr, expected: http.StatusBadRequest},
		{name: "error with explicit 5xx status", resp: withCode(http.StatusServiceUnavailable), err: storeErr, expected: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewWriteHandler(storeFunc(func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
				return tc.resp, tc.err
			}), MessageTypes{WriteV2MessageType})

			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(snappy.Encode(nil, nil)))
			req.Header.Set("Content-Type", ContentTypeHeader(WriteV2MessageType, WriteModeNone))
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			if rec.Code != tc.expected {
				t.Fatalf("expected status code %d, got %d with body %q", tc.expected, rec.Code, rec.Body.String())
			}
			if tc.err != nil && !strings.Contains(rec.Body.String(), tc.err.Error()) {
				t.Fatalf("expected body to contain %q, got %q", tc.err.Error(), rec.Body.String())
			}
		})
	}

	t.Run("non-POST returns 405 with Allow header", func(t *testing.T) {
		h := NewWriteHandler(storeFunc(func(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
			t.Fatal("store must not be called for non-POST requests")
			return nil, nil
		}), MessageTypes{WriteV2MessageType}, WithWriteHandlerMiddlewares())

		for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
			req := httptest.NewRequest(method, "/api/v1/write", nil)
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s: expected status 405, got %d", method, rec.Code)
			}
			if got := rec.Header().Get("Allow"); got != http.MethodPost {
				t.Errorf("%s: Allow header mismatch: want %q, got %q", method, http.MethodPost, got)
			}
		}
	})
}

type mockStorage struct {
	v2Reqs []*writev2.Request
	protos []WriteMessageType
	modes  []WriteMode

	mockCode *int
	mockErr  error
}

func (m *mockStorage) Store(req *http.Request, msgType WriteMessageType, mode WriteMode) (*WriteResponse, error) {
	w := NewWriteResponse()
	if m.mockErr != nil {
		if m.mockCode != nil {
			w.SetStatusCode(*m.mockCode)
		}
		return w, m.mockErr
	}

	// Read the request body.
	serializedRequest, err := io.ReadAll(req.Body)
	if err != nil {
		w.SetStatusCode(http.StatusBadRequest)
		return w, err
	}

	// This test expects v2 only.
	r := &writev2.Request{}
	if err := proto.Unmarshal(serializedRequest, r); err != nil {
		w.SetStatusCode(http.StatusInternalServerError)
		return w, err
	}
	m.v2Reqs = append(m.v2Reqs, r)
	m.protos = append(m.protos, msgType)
	m.modes = append(m.modes, mode)

	// Set stats in response headers.
	w.Add(stats(r))
	w.SetStatusCode(http.StatusNoContent)

	return w, nil
}

// ignoreSentStats ignores the statistics that API.Write computes on the client side,
// for tests that only compare what the Receiver reported.
var ignoreSentStats = cmpopts.IgnoreFields(WriteResponseStats{}, "Attempts", "PayloadBytes", "CompressedPayloadBytes")

func testV2() *writev2.Request {
	s := writev2.NewSymbolTable()
	return &writev2.Request{
		Timeseries: []*writev2.TimeSeries{
			{
				Metadata: &writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
					HelpRef: s.Symbolize("My lovely counter"),
				},
				LabelsRefs: s.SymbolizeLabels([]string{"__name__", "metric1", "foo", "bar1"}, nil),
				Samples: []*writev2.Sample{
					{Value: 1.1, Timestamp: 1214141},
					{Value: 1.5, Timestamp: 1214180},
				},
			},
			{
				Metadata: &writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
					HelpRef: s.Symbolize("My lovely counter"),
				},
				LabelsRefs: s.SymbolizeLabels([]string{"__name__", "metric1", "foo", "bar2"}, nil),
				Samples: []*writev2.Sample{
					{Value: 1231311, Timestamp: 1214141},
					{Value: 1310001, Timestamp: 1214180},
				},
			},
		},
	}
}

func stats(req *writev2.Request) (s WriteResponseStats) {
	s.confirmed = true
	for _, ts := range req.Timeseries {
		s.Samples += len(ts.Samples)
		s.Histograms += len(ts.Histograms)
		s.Exemplars += len(ts.Exemplars)
	}
	return s
}

func TestRemoteAPI_Write_GenericProtoResetsPooledBuffer(t *testing.T) {
	var got []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compressed, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		got, err = snappy.Decode(nil, compressed)
		if err != nil {
			t.Error(err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	client, err := NewAPI(srv.URL, WithAPIHTTPClient(srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	client.bufPool = sync.Pool{New: func() any {
		b := []byte("stale")
		return &b
	}}

	msg := timestamppb.New(time.Unix(123, 456))
	want, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write(context.Background(), WriteV1MessageType, WriteModeNone, msg); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("unexpected payload: got %x, want %x", got, want)
	}
}

func TestRemoteAPI_Write_WithHandler(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		tLogger := slog.Default()
		mStore := &mockStorage{}
		srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		s, err := client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(stats(req), s, cmpopts.IgnoreUnexported(WriteResponseStats{}), ignoreSentStats); diff != "" {
			t.Fatal("unexpected stats", diff)
		}
		if len(mStore.v2Reqs) != 1 {
			t.Fatal("expected 1 v2 request stored, got", mStore.v2Reqs)
		}
		if diff := cmp.Diff(req, mStore.v2Reqs[0], protocmp.Transform()); diff != "" {
			t.Fatal("unexpected request received", diff)
		}
		if mStore.modes[0] != WriteModeNone {
			t.Fatalf("expected mode %q, got %q", WriteModeNone, mStore.modes[0])
		}
	})

	t.Run("success with modes", func(t *testing.T) {
		for _, mode := range []WriteMode{WriteModeNone, WriteModeStateless, WriteModeStatelessST} {
			t.Run("mode="+string(mode), func(t *testing.T) {
				tLogger := slog.Default()
				mStore := &mockStorage{}
				srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType},
					WithWriteHandlerLogger(tLogger),
					WithWriteHandlerAcceptedModes(WriteModes{mode}),
				))
				t.Cleanup(srv.Close)

				client, err := NewAPI(srv.URL,
					WithAPIHTTPClient(srv.Client()),
					WithAPILogger(tLogger),
					WithAPIPath("api/v1/write"),
				)
				if err != nil {
					t.Fatal(err)
				}

				req := testV2()
				s, err := client.Write(context.Background(), WriteV2MessageType, mode, req)
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(stats(req), s, cmpopts.IgnoreUnexported(WriteResponseStats{}), ignoreSentStats); diff != "" {
					t.Fatal("unexpected stats", diff)
				}
				if len(mStore.modes) != 1 || mStore.modes[0] != mode {
					t.Fatalf("expected stored mode %q, got %v", mode, mStore.modes)
				}
			})
		}
	})

	t.Run("unsupported mode returns 415 with RFC 7694 headers", func(t *testing.T) {
		tLogger := slog.Default()
		mStore := &mockStorage{}
		h := NewWriteHandler(mStore, MessageTypes{WriteV2MessageType, WriteV1MessageType},
			WithWriteHandlerLogger(tLogger),
			WithWriteHandlerAcceptedModes(WriteModes{WriteModeNone, WriteModeStatelessST}),
		)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, nil)))
		req.Header.Set("Content-Type", ContentTypeHeader(WriteV2MessageType, WriteModeStateless))
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("expected status 415, got %d: %s", rec.Code, rec.Body.String())
		}
		wantAccept := "application/x-protobuf, application/x-protobuf;proto=prometheus.WriteRequest, application/x-protobuf;proto=io.prometheus.write.v2.Request, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless-st"
		if got := rec.Header().Get("Accept"); got != wantAccept {
			t.Errorf("Accept header mismatch: want %q, got %q", wantAccept, got)
		}
		if got := rec.Header().Get("Accept-Encoding"); got != "" {
			t.Errorf("expected no Accept-Encoding header on mode rejection, got %q", got)
		}
	})

	t.Run("storage error", func(t *testing.T) {
		tLogger := slog.Default()
		mockCode := http.StatusInternalServerError
		mStore := &mockStorage{
			mockErr:  errors.New("storage error"),
			mockCode: &mockCode,
		}
		srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
			WithAPIBackoff(BackoffConfig{
				Min:        1 * time.Second,
				Max:        1 * time.Second,
				MaxRetries: 2,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		_, err = client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !strings.Contains(err.Error(), "storage error") {
			t.Fatalf("expected error to contain 'storage error', got %v", err)
		}
	})

	t.Run("retry callback invoked on retries", func(t *testing.T) {
		tLogger := slog.Default()
		mockCode := http.StatusInternalServerError
		mStore := &mockStorage{
			mockErr:  errors.New("storage error"),
			mockCode: &mockCode,
		}
		srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		var retryCount int
		var retryErrors []error

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
			WithAPIBackoff(BackoffConfig{
				Min:        1 * time.Millisecond,
				Max:        1 * time.Millisecond,
				MaxRetries: 3,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		_, err = client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req,
			WithWriteRetryCallback(func(err error) {
				retryCount++
				retryErrors = append(retryErrors, err)
			}),
		)
		if err == nil {
			t.Fatal("expected error, got nil")
		}

		// Verify callback was invoked for each retry.
		expectedRetries := 3
		if retryCount != expectedRetries {
			t.Fatalf("expected %d retry callback invocations, got %d", expectedRetries, retryCount)
		}

		// Verify errors were passed correctly.
		for i, retryErr := range retryErrors {
			if retryErr == nil {
				t.Fatalf("expected non-nil error for retry %d", i)
			}
			if !strings.Contains(retryErr.Error(), "storage error") {
				t.Fatalf("expected error to contain 'storage error', got %v", retryErr)
			}
		}
	})

	t.Run("context canceled during backoff keeps accumulated stats", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			// Partial write: two samples were stored before the failure.
			w.Header().Set(writtenSamplesHeader, "2")
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPIBackoff(BackoffConfig{
				Min:        time.Minute,
				Max:        time.Minute,
				MaxRetries: 3,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		var retries int
		stats, err := client.Write(ctx, WriteV2MessageType, WriteModeNone, testV2(),
			WithWriteRetryCallback(func(error) {
				// The first attempt failed; cancel while Write waits to retry.
				retries++
				cancel()
			}),
		)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if retries != 1 {
			t.Fatalf("expected 1 retry callback invocation, got %d", retries)
		}
		if stats.Samples != 2 {
			t.Fatalf("expected 2 samples written by the failed attempt, got %+v", stats)
		}
	})

	t.Run("retry callback not invoked on success", func(t *testing.T) {
		tLogger := slog.Default()
		mStore := &mockStorage{}
		srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		callbackInvoked := false
		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		_, err = client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req,
			WithWriteRetryCallback(func(_ error) {
				callbackInvoked = true
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		// Verify callback was not invoked for successful request.
		if callbackInvoked {
			t.Fatal("retry callback should not be invoked on successful request")
		}
	})

	t.Run("async 202 Accepted without written headers succeeds", func(t *testing.T) {
		tLogger := slog.Default()
		srv := httptest.NewServer(NewWriteHandler(&asyncResponseStore{}, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		s, err := client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req)
		if err != nil {
			t.Fatalf("expected no error on 202 Accepted without written headers, got %v", err)
		}
		if !s.Async {
			t.Fatal("expected Async to be true on 202 Accepted response")
		}
		if s.Confirmed() {
			t.Fatal("expected Confirmed() to be false when written headers were omitted")
		}
		if !s.NoDataWritten() {
			t.Fatalf("expected 0 written counts when headers were omitted, got %+v", s)
		}
	})

	t.Run("204 No Content without written headers fails as unconfirmed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPIPath("api/v1/write"),
		)
		if err != nil {
			t.Fatal(err)
		}

		_, err = client.Write(context.Background(), WriteV2MessageType, WriteModeNone, testV2())
		if err == nil {
			t.Fatal("expected error when 204 response omits PRW 2.0 written headers, got nil")
		}
	})

	t.Run("retry logging records context and summary", func(t *testing.T) {
		type logEntry struct {
			level slog.Level
			msg   string
			attrs map[string]any
		}
		var mu sync.Mutex
		var logs []logEntry

		handler := &testLogHandler{
			onRecord: func(r slog.Record) {
				mu.Lock()
				defer mu.Unlock()
				attrs := make(map[string]any)
				r.Attrs(func(a slog.Attr) bool {
					attrs[a.Key] = a.Value.Any()
					return true
				})
				logs = append(logs, logEntry{level: r.Level, msg: r.Message, attrs: attrs})
			},
		}
		tLogger := slog.New(handler)

		var attempts int
		mStore := &retryThenSucceedStorage{
			failTimes: 1,
			attempts:  &attempts,
		}
		srv := httptest.NewServer(NewWriteHandler(mStore, MessageTypes{WriteV2MessageType}, WithWriteHandlerLogger(tLogger)))
		t.Cleanup(srv.Close)

		client, err := NewAPI(srv.URL,
			WithAPIHTTPClient(srv.Client()),
			WithAPILogger(tLogger),
			WithAPIPath("api/v1/write"),
			WithAPIBackoff(BackoffConfig{
				Min:        1 * time.Millisecond,
				Max:        1 * time.Millisecond,
				MaxRetries: 3,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		req := testV2()
		_, err = client.Write(context.Background(), WriteV2MessageType, WriteModeNone, req)
		if err != nil {
			t.Fatalf("expected write to succeed after retry, got %v", err)
		}

		mu.Lock()
		defer mu.Unlock()

		var foundErrorLog, foundDebugLog bool
		for _, entry := range logs {
			if entry.level == slog.LevelError && entry.msg == "failed to send remote write request; retrying after backoff" {
				if r, ok := entry.attrs["retries"]; ok && (r == int64(1) || r == 1) {
					foundErrorLog = true
				}
			}
			if entry.level == slog.LevelDebug && entry.msg == "successfully sent remote write request after retries" {
				if r, ok := entry.attrs["retries"]; ok && (r == int64(1) || r == 1) {
					foundDebugLog = true
				}
			}
		}

		if !foundErrorLog {
			t.Errorf("expected error log with retries attribute during backoff, got logs: %+v", logs)
		}
		if !foundDebugLog {
			t.Errorf("expected debug log with retries summary after retry success, got logs: %+v", logs)
		}
	})

	t.Run("retries exhausted is logged only when the retry limit is reached", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			cancel  bool
			wantLog bool
		}{
			{name: "retry limit reached", wantLog: true},
			{name: "context canceled", cancel: true, wantLog: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var mu sync.Mutex
				var messages []string
				tLogger := slog.New(&testLogHandler{onRecord: func(r slog.Record) {
					mu.Lock()
					defer mu.Unlock()
					messages = append(messages, r.Message)
				}})

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				// Every attempt gets a retryable 500. In the canceled case the
				// context is canceled before the response comes back, so the
				// backoff stops because of ctx and not because of the limit.
				transport := roundTripperFunc(func(*http.Request) (*http.Response, error) {
					if tc.cancel {
						cancel()
					}
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Status:     "500 Internal Server Error",
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				})

				client, err := NewAPI("http://example.com",
					WithAPIHTTPClient(&http.Client{Transport: transport}),
					WithAPILogger(tLogger),
					WithAPIBackoff(BackoffConfig{
						Min:        1 * time.Millisecond,
						Max:        1 * time.Millisecond,
						MaxRetries: 1,
					}),
				)
				if err != nil {
					t.Fatal(err)
				}

				_, err = client.Write(ctx, WriteV2MessageType, WriteModeNone, testV2())
				if err == nil {
					t.Fatal("expected write to fail")
				}

				mu.Lock()
				defer mu.Unlock()
				logged := false
				for _, m := range messages {
					if m == "remote write request failed; retries exhausted" {
						logged = true
					}
				}
				if logged != tc.wantLog {
					t.Errorf("retries exhausted logged = %v, want %v; logs: %v", logged, tc.wantLog, messages)
				}
			})
		}
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type retryThenSucceedStorage struct {
	failTimes int
	attempts  *int
}

func (s *retryThenSucceedStorage) Store(req *http.Request, _ WriteMessageType, _ WriteMode) (*WriteResponse, error) {
	*s.attempts++
	w := NewWriteResponse()
	if *s.attempts <= s.failTimes {
		w.SetStatusCode(http.StatusInternalServerError)
		return w, errors.New("temporary storage error")
	}
	serializedRequest, err := io.ReadAll(req.Body)
	if err != nil {
		w.SetStatusCode(http.StatusBadRequest)
		return w, err
	}
	r := &writev2.Request{}
	if err := proto.Unmarshal(serializedRequest, r); err != nil {
		w.SetStatusCode(http.StatusInternalServerError)
		return w, err
	}
	w.Add(stats(r))
	w.SetStatusCode(http.StatusNoContent)
	return w, nil
}

type testLogHandler struct {
	onRecord func(slog.Record)
}

func (h *testLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *testLogHandler) Handle(_ context.Context, r slog.Record) error {
	if h.onRecord != nil {
		h.onRecord(r)
	}
	return nil
}
func (h *testLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *testLogHandler) WithGroup(_ string) slog.Handler      { return h }

type asyncResponseStore struct{}

func (*asyncResponseStore) Store(*http.Request, WriteMessageType, WriteMode) (*WriteResponse, error) {
	w := NewWriteResponse()
	w.SetStatusCode(http.StatusAccepted)
	return w, nil
}

func TestSnappyDecodeMiddleware(t *testing.T) {
	tLogger := slog.Default()

	var gotRequest *writev2.Request
	successHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("failed to read body: %v", err)
		}
		gotRequest = &writev2.Request{}
		if err := proto.Unmarshal(b, gotRequest); err != nil {
			t.Fatalf("failed to unmarshal request: %v", err)
		}

		w.WriteHeader(http.StatusOK)
	})

	mw := SnappyDecodeMiddleware(tLogger)(successHandler)

	t.Run("success", func(t *testing.T) {
		expReq := testV2()
		serializedExpReq, err := proto.Marshal(expReq)
		if err != nil {
			t.Fatal(err)
		}
		compressedExpReq := snappy.Encode(nil, serializedExpReq)

		for _, tc := range []struct {
			name    string
			headers []string
		}{
			{name: "lowercase snappy", headers: []string{"snappy"}},
			{name: "uppercase SNAPPY", headers: []string{"SNAPPY"}},
			{name: "mixed-case Snappy", headers: []string{"Snappy"}},
			{name: "whitespace around snappy", headers: []string{" \tsnappy\t "}},
			{name: "empty list elements with snappy", headers: []string{", snappy, "}},
			{name: "empty header line plus snappy line", headers: []string{"", "snappy"}},
			{name: "omitted Content-Encoding header", headers: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// Populated by successHandler.
				gotRequest = nil

				r := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressedExpReq))
				for _, h := range tc.headers {
					r.Header.Add("Content-Encoding", h)
				}
				rw := httptest.NewRecorder()

				mw.ServeHTTP(rw, r)

				if rw.Code != http.StatusOK {
					t.Fatalf("expected status 200, got %d: %s", rw.Code, rw.Body.String())
				}
				if diff := cmp.Diff(expReq, gotRequest, protocmp.Transform()); diff != "" {
					t.Fatalf("unexpected request after decoding: %s", diff)
				}
			})
		}
	})

	t.Run("unsupported encoding returns 415 with Accept-Encoding", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			headers []string
		}{
			{name: "gzip", headers: []string{"gzip"}},
			{name: "identity", headers: []string{"identity"}},
			{name: "parameterized snappy", headers: []string{"snappy;q=1"}},
			{name: "comma-separated snappy and gzip", headers: []string{"snappy, gzip"}},
			{name: "duplicate snappy", headers: []string{"snappy, snappy"}},
			{name: "multiple header lines snappy then gzip", headers: []string{"snappy", "gzip"}},
			{name: "multiple header lines empty then gzip", headers: []string{"", "gzip"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader([]byte("test")))
				for _, h := range tc.headers {
					r.Header.Add("Content-Encoding", h)
				}
				rw := httptest.NewRecorder()

				mw.ServeHTTP(rw, r)

				if rw.Code != http.StatusUnsupportedMediaType {
					t.Fatalf("expected status 415, got %d", rw.Code)
				}
				if got := rw.Header().Get("Accept-Encoding"); got != string(SnappyBlockCompression) {
					t.Errorf("Accept-Encoding header mismatch: want %q, got %q", SnappyBlockCompression, got)
				}
			})
		}
	})

	t.Run("crafted_decode_len", func(t *testing.T) {
		// Snappy format: varint(decoded_len) + compressed_data
		// For a claimed size of 33MB (exceeds 32MB limit), we need varint encoding
		dst := make([]byte, binary.MaxVarintLen64)
		binary.PutUvarint(dst, uint64(33*1024*1024))
		// Add some dummy compressed data. Doesn't need to be valid.
		dst = append(dst, []byte{0x00, 0x01, 0x02}...)

		r := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(dst))
		r.Header.Set("Content-Encoding", "snappy")
		rw := httptest.NewRecorder()

		mw.ServeHTTP(rw, r)

		if rw.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rw.Code)
		}

		body := rw.Body.String()
		if !strings.Contains(body, "decoded size exceeds the") {
			t.Fatalf("expected decoded size exceeds error, got: %s", body)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		// Completely invalid snappy data
		invalidData := []byte{0xff, 0xff, 0xff, 0xff}

		r := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(invalidData))
		r.Header.Set("Content-Encoding", "snappy")
		rw := httptest.NewRecorder()

		mw.ServeHTTP(rw, r)

		if rw.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rw.Code)
		}

		body := rw.Body.String()
		if !strings.Contains(body, "corrupt input") {
			t.Fatalf("expected error message about corrupt input, got: %s", body)
		}
	})
}

// scriptedStep is one response of a scriptedTransport.
type scriptedStep struct {
	status     int
	retryAfter string
	samples    int   // Written in the X-Prometheus-Remote-Write-Samples-Written header, if non-zero.
	err        error // Fails the round trip like a network error would.
}

// scriptedTransport answers requests with the given steps in order, repeating the
// last one, and records what it was sent. It does not use the network, so it also
// works inside a synctest bubble.
type scriptedTransport struct {
	mu      sync.Mutex
	steps   []scriptedStep
	bodies  [][]byte // Decompressed request bodies.
	sizes   []int    // Request body sizes as sent, so compressed.
	retries []string // Retry-Attempt request headers.
}

func (s *scriptedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	compressed, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	body, err := snappy.Decode(nil, compressed)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	step := s.steps[min(len(s.bodies), len(s.steps)-1)]
	s.bodies = append(s.bodies, body)
	s.sizes = append(s.sizes, len(compressed))
	s.retries = append(s.retries, r.Header.Get("Retry-Attempt"))
	if step.err != nil {
		return nil, step.err
	}
	h := http.Header{}
	if step.retryAfter != "" {
		h.Set("Retry-After", step.retryAfter)
	}
	if step.samples > 0 {
		h.Set(writtenSamplesHeader, strconv.Itoa(step.samples))
	}
	return &http.Response{
		StatusCode: step.status,
		Status:     strconv.Itoa(step.status) + " " + http.StatusText(step.status),
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    r,
	}, nil
}

// seriesRequest returns a v2 request with n series with a sample each.
func seriesRequest(n int) *writev2.Request {
	st := writev2.NewSymbolTable()
	req := &writev2.Request{}
	for i := range n {
		req.Timeseries = append(req.Timeseries, &writev2.TimeSeries{
			LabelsRefs: st.SymbolizeLabels([]string{"__name__", "metric", "idx", strconv.Itoa(i)}, nil),
			Samples:    []*writev2.Sample{{Value: float64(i), Timestamp: int64(1000 + i)}},
		})
	}
	req.Symbols = st.Symbols()
	return req
}

func scriptedAPI(t testing.TB, steps []scriptedStep, backoff BackoffConfig, opts ...APIOption) (*API, *scriptedTransport) {
	t.Helper()
	tr := &scriptedTransport{steps: steps}
	api, err := NewAPI("http://remote.example", append([]APIOption{
		WithAPIHTTPClient(&http.Client{Transport: tr}),
		WithAPIBackoff(backoff),
	}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return api, tr
}

func decodedSeries(t testing.TB, body []byte) int {
	t.Helper()
	var req writev2.Request
	if err := proto.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	return len(req.Timeseries)
}

func TestRemoteAPI_Write_SentStats(t *testing.T) {
	for _, tc := range []struct {
		name    string
		msgType WriteMessageType
		msg     proto.Message
		status  int
	}{
		{name: "v2", msgType: WriteV2MessageType, msg: seriesRequest(7), status: http.StatusNoContent},
		{name: "v1 generic proto", msgType: WriteV1MessageType, msg: timestamppb.New(time.Unix(123, 456)), status: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, tr := scriptedAPI(t, []scriptedStep{{status: tc.status, samples: 7}}, BackoffConfig{})

			stats, err := api.Write(context.Background(), tc.msgType, WriteModeNone, tc.msg)
			if err != nil {
				t.Fatal(err)
			}

			encoded, err := proto.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			if stats.Attempts != 1 {
				t.Fatalf("expected 1 attempt, got %d", stats.Attempts)
			}
			if stats.PayloadBytes != len(encoded) {
				t.Fatalf("expected %d payload bytes, got %d", len(encoded), stats.PayloadBytes)
			}
			if want := len(snappy.Encode(nil, encoded)); stats.CompressedPayloadBytes != want {
				t.Fatalf("expected %d compressed payload bytes, got %d", want, stats.CompressedPayloadBytes)
			}
			if len(tr.sizes) != 1 || stats.CompressedPayloadBytes != tr.sizes[0] {
				t.Fatalf("compressed payload bytes %d do not match the %v bytes on the wire", stats.CompressedPayloadBytes, tr.sizes)
			}
		})
	}

	t.Run("failed write still reports what was sent", func(t *testing.T) {
		api, _ := scriptedAPI(t, []scriptedStep{{status: http.StatusBadRequest}}, BackoffConfig{})

		req := seriesRequest(3)
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, req)
		if err == nil {
			t.Fatal("expected an error")
		}
		if stats.Attempts != 1 || stats.PayloadBytes != proto.Size(req) || stats.CompressedPayloadBytes == 0 {
			t.Fatalf("unexpected stats after a rejected write: %+v", stats)
		}
	})
}

func TestWriteResponseStats_AddSentStats(t *testing.T) {
	s := WriteResponseStats{Attempts: 1, PayloadBytes: 100, CompressedPayloadBytes: 40}
	s.Add(WriteResponseStats{Attempts: 1, PayloadBytes: 60, CompressedPayloadBytes: 25})
	if want := (WriteResponseStats{Attempts: 2, PayloadBytes: 60, CompressedPayloadBytes: 25}); s != want {
		t.Fatalf("expected %+v, got %+v", want, s)
	}

	// Stats from a Receiver do not carry sent sizes and must not clear them.
	s.Add(WriteResponseStats{Samples: 5})
	if want := (WriteResponseStats{Attempts: 2, Samples: 5, PayloadBytes: 60, CompressedPayloadBytes: 25}); s != want {
		t.Fatalf("expected %+v, got %+v", want, s)
	}
}

func TestRemoteAPI_Write_RetryHook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const backoff = 10 * time.Millisecond
		api, tr := scriptedAPI(t, []scriptedStep{
			{status: http.StatusInternalServerError},
			{status: http.StatusTooManyRequests, retryAfter: "2"},
			{status: http.StatusNoContent, samples: 3},
		}, BackoffConfig{Min: backoff, Max: backoff, MaxRetries: 5})

		var (
			infos     []RetryInfo
			callbacks []error
		)
		start := time.Now()
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(3),
			WithWriteRetryCallback(func(err error) { callbacks = append(callbacks, err) }),
			WithWriteRetryHook(func(i RetryInfo) { infos = append(infos, i) }),
		)
		if err != nil {
			t.Fatal(err)
		}

		if len(infos) != 2 {
			t.Fatalf("expected 2 retry hook calls, got %+v", infos)
		}
		// The hook reports the delay Write really waits, Retry-After included.
		for i, want := range []struct {
			status     int
			retryAfter time.Duration
			delay      time.Duration
		}{
			{http.StatusInternalServerError, 0, backoff},
			{http.StatusTooManyRequests, 2 * time.Second, 2*time.Second + backoff},
		} {
			got := infos[i]
			if got.Retry != i+1 || got.StatusCode != want.status || got.RetryAfter != want.retryAfter || got.Delay != want.delay {
				t.Fatalf("retry %d: unexpected info %+v, want %+v", i+1, got, want)
			}
			if got.Err == nil || !strings.Contains(got.Err.Error(), strconv.Itoa(want.status)) {
				t.Fatalf("retry %d: expected an error mentioning the status, got %v", i+1, got.Err)
			}
			// The existing callback keeps getting the very same error.
			if !errors.Is(callbacks[i], got.Err) {
				t.Fatalf("retry %d: callback got %v, hook got %v", i+1, callbacks[i], got.Err)
			}
		}
		if want := infos[0].Delay + infos[1].Delay; time.Since(start) != want {
			t.Fatalf("expected Write to wait %v in total, waited %v", want, time.Since(start))
		}
		if want := []string{"", "1", "2"}; !cmp.Equal(tr.retries, want) {
			t.Fatalf("expected Retry-Attempt headers %q, got %q", want, tr.retries)
		}
		if stats.Attempts != 3 || stats.Samples != 3 {
			t.Fatalf("unexpected stats %+v", stats)
		}
	})

	t.Run("network error has no status code", func(t *testing.T) {
		netErr := errors.New("connection refused")
		api, _ := scriptedAPI(t, []scriptedStep{{err: netErr}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 1})

		var infos []RetryInfo
		_, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
			WithWriteRetryHook(func(i RetryInfo) { infos = append(infos, i) }),
		)
		if err == nil || !strings.Contains(err.Error(), netErr.Error()) {
			t.Fatalf("expected %v, got %v", netErr, err)
		}
		if len(infos) != 1 || infos[0].StatusCode != 0 || infos[0].RetryAfter != 0 || !errors.Is(infos[0].Err, netErr) {
			t.Fatalf("unexpected retry infos %+v", infos)
		}
	})

	t.Run("not invoked for a non retryable status", func(t *testing.T) {
		api, _ := scriptedAPI(t, []scriptedStep{{status: http.StatusBadRequest}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 3})

		_, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
			WithWriteRetryHook(func(i RetryInfo) { t.Errorf("unexpected retry hook call %+v", i) }),
		)
		if err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("context canceled during backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusServiceUnavailable}}, BackoffConfig{Min: time.Minute, Max: time.Minute, MaxRetries: 3})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var hooks int
			stats, err := api.Write(ctx, WriteV2MessageType, WriteModeNone, seriesRequest(2),
				WithWriteRetryHook(func(i RetryInfo) {
					hooks++
					if i.Delay < time.Minute {
						t.Errorf("expected the real backoff in the hook, got %v", i.Delay)
					}
					cancel()
				}),
				WithWriteRefresh(func(int) (any, error) {
					t.Error("refresh must not run once the context is done")
					return nil, ErrNothingToSend
				}),
			)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			if hooks != 1 || len(tr.bodies) != 1 {
				t.Fatalf("expected 1 hook call and 1 request, got %d and %d", hooks, len(tr.bodies))
			}
			if stats.Attempts != 1 || stats.CompressedPayloadBytes != tr.sizes[0] {
				t.Fatalf("expected the stats of the first attempt, got %+v", stats)
			}
		})
	})
}

func TestRemoteAPI_Write_Refresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, tr := scriptedAPI(t, []scriptedStep{
			{status: http.StatusInternalServerError},
			{status: http.StatusTooManyRequests, retryAfter: "1"},
			{status: http.StatusNoContent, samples: 1},
		}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 5})

		// Every retry sends a smaller batch, like a sender that drops samples that got too old.
		batches := map[int]*writev2.Request{1: seriesRequest(10), 2: seriesRequest(1)}
		var attempts []int
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(40),
			WithWriteRefresh(func(retry int) (any, error) {
				attempts = append(attempts, retry)
				return batches[retry], nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}

		if want := []int{1, 2}; !cmp.Equal(attempts, want) {
			t.Fatalf("expected refresh calls for retries %v, got %v", want, attempts)
		}
		if len(tr.bodies) != 3 {
			t.Fatalf("expected 3 requests, got %d", len(tr.bodies))
		}
		for i, want := range []int{40, 10, 1} {
			if got := decodedSeries(t, tr.bodies[i]); got != want {
				t.Fatalf("request %d: expected %d series, got %d", i, want, got)
			}
		}
		last := batches[2]
		if stats.Attempts != 3 || stats.Samples != 1 {
			t.Fatalf("unexpected stats %+v", stats)
		}
		// The sizes are the ones of the batch that was accepted, not of the first one.
		if stats.PayloadBytes != proto.Size(last) || stats.CompressedPayloadBytes != tr.sizes[2] {
			t.Fatalf("expected sizes of the last batch (%d, %d), got %+v", proto.Size(last), tr.sizes[2], stats)
		}
		if tr.sizes[0] <= tr.sizes[1] || tr.sizes[1] <= tr.sizes[2] {
			t.Fatalf("expected shrinking request bodies, got %v", tr.sizes)
		}
	})

	t.Run("not called when the first attempt succeeds", func(t *testing.T) {
		api, _ := scriptedAPI(t, []scriptedStep{{status: http.StatusNoContent, samples: 1}}, BackoffConfig{})
		_, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
			WithWriteRefresh(func(int) (any, error) {
				t.Error("refresh must only run before a retry")
				return nil, ErrNothingToSend
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("not called after the last retry failed", func(t *testing.T) {
		api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusInternalServerError}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 2})
		var calls int
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
			WithWriteRefresh(func(int) (any, error) {
				calls++
				return seriesRequest(1), nil
			}),
		)
		if err == nil {
			t.Fatal("expected an error")
		}
		if calls != 2 || len(tr.bodies) != 3 || stats.Attempts != 3 {
			t.Fatalf("expected 2 refreshes for 3 requests, got %d refreshes, %d requests, stats %+v", calls, len(tr.bodies), stats)
		}
	})

	t.Run("ErrNothingToSend ends the call without an error", func(t *testing.T) {
		api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusInternalServerError, samples: 2}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 5})
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(4),
			WithWriteRefresh(func(int) (any, error) {
				// Every sample got too old; the sentinel may be wrapped.
				return nil, fmt.Errorf("all %d series expired: %w", 4, ErrNothingToSend)
			}),
		)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if len(tr.bodies) != 1 {
			t.Fatalf("expected no request after the refresh gave up, got %d requests", len(tr.bodies))
		}
		// What the failed attempt got written is still reported.
		if stats.Attempts != 1 || stats.Samples != 2 || stats.PayloadBytes != proto.Size(seriesRequest(4)) {
			t.Fatalf("unexpected stats %+v", stats)
		}
	})

	t.Run("refresh error is returned with the stats so far", func(t *testing.T) {
		api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusInternalServerError}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 5})
		boom := errors.New("boom")
		stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
			WithWriteRefresh(func(int) (any, error) { return nil, boom }),
		)
		if !errors.Is(err, boom) {
			t.Fatalf("expected %v, got %v", boom, err)
		}
		if len(tr.bodies) != 1 || stats.Attempts != 1 {
			t.Fatalf("expected a single attempt, got %d requests and stats %+v", len(tr.bodies), stats)
		}
	})

	t.Run("message that cannot be encoded is an error", func(t *testing.T) {
		for _, msg := range []any{nil, "not a proto message"} {
			api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusInternalServerError}}, BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 5})
			_, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(1),
				WithWriteRefresh(func(int) (any, error) { return msg, nil }),
			)
			if err == nil || !strings.Contains(err.Error(), "unknown message type") {
				t.Fatalf("msg %v: expected an unknown message type error, got %v", msg, err)
			}
			if len(tr.bodies) != 1 {
				t.Fatalf("msg %v: expected no retry with a message that cannot be encoded, got %d requests", msg, len(tr.bodies))
			}
		}
	})

	t.Run("validation still happens before the first attempt", func(t *testing.T) {
		api, tr := scriptedAPI(t, []scriptedStep{{status: http.StatusNoContent}}, BackoffConfig{})
		_, err := api.Write(context.Background(), WriteV1MessageType, WriteModeStateless, seriesRequest(1),
			WithWriteRefresh(func(int) (any, error) {
				t.Error("refresh must not run")
				return nil, ErrNothingToSend
			}),
		)
		if err == nil {
			t.Fatal("expected a mode validation error")
		}
		if len(tr.bodies) != 0 {
			t.Fatalf("expected no request, got %d", len(tr.bodies))
		}
	})
}

// TestRemoteAPI_Write_RefreshConcurrent sends refreshed payloads of changing sizes from
// many goroutines through a real HTTP server and checks the stats stay right while the
// pooled buffers are shared. It does not prove buffers are kept out of the pool while a
// transport may still read them, TestRemoteAPI_Write_RefreshKeepsPreviousBody does.
func TestRemoteAPI_Write_RefreshConcurrent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compressed, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		body, err := snappy.Decode(nil, compressed)
		if err != nil {
			t.Error(err)
			return
		}
		var req writev2.Request
		if err := proto.Unmarshal(body, &req); err != nil {
			t.Error(err)
			return
		}
		// Fail until the batch is down to a single series, answering before the body of
		// larger batches would have been read by a lazier server.
		if len(req.Timeseries) > 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set(writtenSamplesHeader, "1")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	api, err := NewAPI(srv.URL,
		WithAPIHTTPClient(srv.Client()),
		WithAPIBackoff(BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 10}),
	)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 20 {
				n := 4 + g + i
				stats, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(n),
					WithWriteRefresh(func(retry int) (any, error) {
						return seriesRequest(max(n-retry*4, 1)), nil
					}),
				)
				if err != nil {
					t.Errorf("goroutine %d write %d: %v", g, i, err)
					return
				}
				if stats.Samples != 1 || stats.PayloadBytes != proto.Size(seriesRequest(1)) {
					t.Errorf("goroutine %d write %d: unexpected stats %+v", g, i, stats)
					return
				}
			}
		})
	}
	wg.Wait()
}

// lateReadTransport answers every request at once with a failure, without reading the
// body, and hands the body to the test. A real transport can do the same when the server
// answers before the request was sent completely.
type lateReadTransport struct {
	bodies []io.ReadCloser
	fail   int // Number of requests answered with a 500 before the first 204.
}

func (l *lateReadTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	l.bodies = append(l.bodies, r.Body)
	status := http.StatusInternalServerError
	h := http.Header{}
	if len(l.bodies) > l.fail {
		status = http.StatusNoContent
		h.Set(writtenSamplesHeader, "1")
	}
	return &http.Response{StatusCode: status, Status: strconv.Itoa(status), Header: h, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
}

// TestRemoteAPI_Write_RefreshKeepsPreviousBody reads the body of every request only
// after Write has finished, which is the worst case for a transport still reading after
// Do returned. Each body must still hold the message of its own request, so Write must
// not hand a buffer back to the pool while the request that used it may still be read.
// It uses as many requests as Write keeps buffers for, see the next test for more.
func TestRemoteAPI_Write_RefreshKeepsPreviousBody(t *testing.T) {
	tr := &lateReadTransport{fail: 2}
	api, err := NewAPI("http://remote.example",
		WithAPIHTTPClient(&http.Client{Transport: tr}),
		WithAPIBackoff(BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 10}),
	)
	if err != nil {
		t.Fatal(err)
	}

	sizes := []int{5, 3, 1}
	if _, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(sizes[0]),
		WithWriteRefresh(func(retry int) (any, error) { return seriesRequest(sizes[retry]), nil }),
	); err != nil {
		t.Fatal(err)
	}
	if len(tr.bodies) != len(sizes) {
		t.Fatalf("expected %d requests, got %d", len(sizes), len(tr.bodies))
	}
	for i, body := range tr.bodies {
		compressed, err := io.ReadAll(body)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := snappy.Decode(nil, compressed)
		if err != nil {
			t.Fatalf("request %d: body was overwritten: %v", i, err)
		}
		if got := decodedSeries(t, decoded); got != sizes[i] {
			t.Fatalf("request %d: expected %d series, got %d", i, sizes[i], got)
		}
	}
}

// TestRemoteAPI_Write_RefreshBoundsRetiredBuffers checks that a long retrying Write
// does not keep one buffer per retry out of the pool.
func TestRemoteAPI_Write_RefreshBoundsRetiredBuffers(t *testing.T) {
	if retiredBuffers < 1 {
		t.Fatal("the previous request body must be kept out of the pool")
	}
	// The bodies of requests older than retiredBuffers+1 may be reused by later ones,
	// which is the memory bound; the newest ones must stay intact.
	tr := &lateReadTransport{fail: 12}
	api, err := NewAPI("http://remote.example",
		WithAPIHTTPClient(&http.Client{Transport: tr}),
		WithAPIBackoff(BackoffConfig{Min: time.Millisecond, Max: time.Millisecond, MaxRetries: 20}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := api.Write(context.Background(), WriteV2MessageType, WriteModeNone, seriesRequest(13),
		WithWriteRefresh(func(retry int) (any, error) { return seriesRequest(13 - retry), nil }),
	); err != nil {
		t.Fatal(err)
	}
	for i := len(tr.bodies) - 1 - retiredBuffers; i < len(tr.bodies); i++ {
		compressed, err := io.ReadAll(tr.bodies[i])
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := snappy.Decode(nil, compressed)
		if err != nil {
			t.Fatalf("request %d: body was overwritten: %v", i, err)
		}
		if got := decodedSeries(t, decoded); got != 13-i {
			t.Fatalf("request %d: expected %d series, got %d", i, 13-i, got)
		}
	}
}
