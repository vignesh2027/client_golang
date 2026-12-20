// Copyright The Prometheus Authors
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

package exemplar_test

import (
	"context"
	"fmt"
	"net/http"

	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/exemplar"
)

type traceKey struct{}

// This example attaches the trace ID of the current request to a latency
// histogram and a request counter.
//
// The extractor is built from a function that reads the trace from the
// context. Here the function is a stand-in, so that the example does not need
// a tracing library. With OpenTelemetry it looks like this (using
// go.opentelemetry.io/otel/trace):
//
//	extractor := exemplar.NewTraceExtractor(func(ctx context.Context) (string, string, bool) {
//		sc := trace.SpanContextFromContext(ctx)
//		if !sc.IsValid() {
//			return "", "", false
//		}
//		return sc.TraceID().String(), sc.SpanID().String(), sc.IsSampled()
//	})
//
// Neither the prometheus module nor this package depends on OpenTelemetry.
func Example() {
	extractor := exemplar.NewTraceExtractor(func(ctx context.Context) (string, string, bool) {
		id, ok := ctx.Value(traceKey{}).(string)
		return id, "00f067aa0ba902b7", ok
	})

	requests := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Number of handled requests.",
	})
	latency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "Request latency.",
		Buckets: []float64{0.1, 1},
	})

	handle := func(ctx context.Context) {
		// Records the duration with an exemplar when the request is part of a
		// sampled trace, and without one otherwise.
		timer := prometheus.NewTimer(latency)
		defer exemplar.ObserveDuration(ctx, timer, extractor)

		exemplar.Inc(ctx, requests, extractor)
	}

	handle(context.WithValue(context.Background(), traceKey{}, "4bf92f3577b34da6a3ce929d0e0e4736"))

	m := &dto.Metric{}
	if err := requests.Write(m); err != nil {
		fmt.Println(err)
		return
	}
	for _, l := range m.GetCounter().GetExemplar().GetLabel() {
		fmt.Printf("%s=%s\n", l.GetName(), l.GetValue())
	}
	// Output:
	// span_id=00f067aa0ba902b7
	// trace_id=4bf92f3577b34da6a3ce929d0e0e4736
}

// This example takes the trace from the traceparent header of the incoming
// request, for a service that forwards trace context but does not run a tracer.
func ExampleNewTraceparentExtractor() {
	type headerKey struct{}

	// A middleware would store the header like this.
	req, _ := http.NewRequest(http.MethodGet, "http://example.com/", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	ctx := context.WithValue(req.Context(), headerKey{}, req.Header.Get("traceparent"))

	extractor := exemplar.NewTraceparentExtractor(func(ctx context.Context) string {
		s, _ := ctx.Value(headerKey{}).(string)
		return s
	}, exemplar.WithTraceIDLabel("traceID"))

	labels, ok := extractor(ctx)
	fmt.Println(ok, labels["traceID"])
	// Output:
	// true 4bf92f3577b34da6a3ce929d0e0e4736
}

// A summary cannot carry exemplars. The helpers record the value anyway.
func ExampleObserve() {
	summary := prometheus.NewSummary(prometheus.SummaryOpts{Name: "work_seconds", Help: "Work."})
	extractor := exemplar.NewTraceExtractor(func(context.Context) (string, string, bool) {
		return "4bf92f3577b34da6a3ce929d0e0e4736", "", true
	})

	exemplar.Observe(context.Background(), summary, 0.3, extractor)

	m := &dto.Metric{}
	if err := summary.Write(m); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(m.GetSummary().GetSampleCount())
	// Output:
	// 1
}
