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

// Package exemplar attaches trace-aware exemplars to observations and counter
// increments without importing any tracing library.
//
// The prometheus package already lets a Histogram or a Counter carry an
// exemplar through [prometheus.ExemplarObserver] and
// [prometheus.ExemplarAdder]. Using those interfaces directly means a type
// assertion at every call site, a decision about what to do when the metric
// does not support exemplars, and code that pulls the trace and span IDs out of
// a context.Context. This package wraps that boilerplate.
//
// An [Extractor] turns a context into exemplar labels. [NewTraceExtractor]
// builds one from a small function that returns the trace ID, the span ID and
// the sampled flag, which is easy to write on top of OpenTelemetry or any other
// tracer; the example in this package shows the OpenTelemetry wiring.
// [NewTraceparentExtractor] builds one from a W3C Trace Context traceparent
// value.
//
// [Observe], [Add], [Inc] and [ObserveDuration] then record the value together
// with the exemplar. They never panic because of the exemplar: if the metric
// does not implement the exemplar interfaces, if the extractor reports that
// there is nothing to attach, or if the labels the extractor returned are not
// valid exemplar labels, the value is recorded without an exemplar. A value
// that the metric itself rejects, such as a negative counter increment, still
// panics exactly like the underlying method.
package exemplar
