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

package exemplar

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// DefaultTraceIDLabel is the exemplar label name used for the trace ID
	// unless WithTraceIDLabel says otherwise. It is the name the OpenMetrics
	// specification and the exposition code of this module treat specially.
	DefaultTraceIDLabel = "trace_id"
	// DefaultSpanIDLabel is the exemplar label name used for the span ID
	// unless WithSpanIDLabel says otherwise.
	DefaultSpanIDLabel = "span_id"
)

// Extractor derives exemplar labels from a context. It returns false if the
// context carries nothing worth attaching, for example because there is no
// active trace. An Extractor must not modify the returned map after returning
// it. An Extractor must be safe for concurrent use.
type Extractor func(ctx context.Context) (prometheus.Labels, bool)

// TraceInfo reads the identity of the current trace from a context. It returns
// the trace ID and the span ID in the textual form that should show up in the
// exemplar (for W3C trace context that is lowercase hex), and whether the trace
// is sampled. An empty traceID means there is no active trace. TraceInfo must
// be safe for concurrent use.
type TraceInfo func(ctx context.Context) (traceID, spanID string, sampled bool)

type traceConfig struct {
	traceIDLabel string
	spanIDLabel  string
	sampledOnly  bool
}

// TraceOption configures an Extractor built by NewTraceExtractor or
// NewTraceparentExtractor.
type TraceOption func(*traceConfig)

// WithTraceIDLabel sets the exemplar label name that carries the trace ID. The
// default is DefaultTraceIDLabel. An empty name is ignored. A name that is not
// a valid exemplar label name makes every exemplar invalid, so the helpers
// record plain values instead.
func WithTraceIDLabel(name string) TraceOption {
	return func(c *traceConfig) {
		if name != "" {
			c.traceIDLabel = name
		}
	}
}

// WithSpanIDLabel sets the exemplar label name that carries the span ID. The
// default is DefaultSpanIDLabel. An empty name leaves the span ID out of the
// exemplar.
func WithSpanIDLabel(name string) TraceOption {
	return func(c *traceConfig) {
		c.spanIDLabel = name
	}
}

// WithSampledOnly controls whether only sampled traces produce an exemplar. It
// defaults to true, because an exemplar that points to a trace that was never
// recorded is a dead link in the UI. Pass false to also attach exemplars for
// unsampled traces, for example when the tracing backend makes its sampling
// decision after the fact.
func WithSampledOnly(sampledOnly bool) TraceOption {
	return func(c *traceConfig) {
		c.sampledOnly = sampledOnly
	}
}

func newTraceConfig(opts []TraceOption) traceConfig {
	c := traceConfig{
		traceIDLabel: DefaultTraceIDLabel,
		spanIDLabel:  DefaultSpanIDLabel,
		sampledOnly:  true,
	}
	for _, o := range opts {
		if o != nil {
			o(&c)
		}
	}
	return c
}

// NewTraceExtractor returns an Extractor that calls info and turns the result
// into an exemplar with a trace ID label and, if the span ID is not empty, a
// span ID label. By default the trace is only used if it is sampled; see
// WithSampledOnly. A nil info yields an Extractor that never attaches
// anything.
//
// The returned Extractor allocates a label map only when it produces an
// exemplar, so a context without a sampled trace costs just the call to info.
func NewTraceExtractor(info TraceInfo, opts ...TraceOption) Extractor {
	cfg := newTraceConfig(opts)
	if info == nil {
		return func(context.Context) (prometheus.Labels, bool) { return nil, false }
	}
	return func(ctx context.Context) (prometheus.Labels, bool) {
		traceID, spanID, sampled := info(ctx)
		if traceID == "" || (cfg.sampledOnly && !sampled) {
			return nil, false
		}
		n := 1
		if spanID != "" && cfg.spanIDLabel != "" && cfg.spanIDLabel != cfg.traceIDLabel {
			n = 2
		}
		labels := make(prometheus.Labels, n)
		labels[cfg.traceIDLabel] = traceID
		if n == 2 {
			labels[cfg.spanIDLabel] = spanID
		}
		return labels, true
	}
}
