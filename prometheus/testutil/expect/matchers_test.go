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

package expect_test

import (
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil/expect"
)

// newFixture returns a registry with one metric of every supported type.
func newFixture(t testing.TB) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "requests_total", Help: "Requests."}, []string{"job", "code"})
	requests.WithLabelValues("api", "200").Add(10)
	requests.WithLabelValues("api", "500").Add(3)
	requests.WithLabelValues("web", "200").Add(7)

	queue := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "queue_depth", Help: "Depth."}, []string{"queue"})
	queue.WithLabelValues("jobs").Set(5)
	queue.WithLabelValues("mail").Set(0)

	untyped := prometheus.NewUntypedFunc(prometheus.UntypedOpts{Name: "legacy_value", Help: "Untyped."}, func() float64 { return 2.5 })

	summary := prometheus.NewSummary(prometheus.SummaryOpts{Name: "rpc_seconds", Help: "RPC."})
	for _, v := range []float64{1, 2, 3} {
		summary.Observe(v)
	}

	hist := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "latency_seconds", Help: "Latency.", Buckets: []float64{1, 2}})
	for _, v := range []float64{0.5, 1.5, 2} {
		hist.Observe(v)
	}

	native := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "native_seconds", Help: "Native.", NativeHistogramBucketFactor: 1.1})
	for _, v := range []float64{1, 2, 3} {
		native.Observe(v)
	}

	reg.MustRegister(requests, queue, untyped, summary, hist, native)
	return reg
}

func TestMatchers(t *testing.T) {
	reg := newFixture(t)

	for _, tc := range []struct {
		name     string
		selector string
		matcher  expect.Matcher
		want     string // Expected error, empty if the expectation holds.
	}{
		{name: "equals counter", selector: `requests_total{job="api",code="200"}`, matcher: expect.Equals(10)},
		{name: "equals gauge", selector: `queue_depth{queue="jobs"}`, matcher: expect.Equals(5)},
		{name: "equals untyped", selector: `legacy_value`, matcher: expect.Equals(2.5)},
		{
			name: "equals wrong value", selector: `queue_depth{queue="jobs"}`, matcher: expect.Equals(6),
			want: `queue_depth{queue="jobs"} Equals(6): queue_depth{queue="jobs"} has value 5`,
		},
		{
			name: "equals all selected series", selector: `requests_total{code="200"}`, matcher: expect.Equals(10),
			want: `requests_total{code="200"} Equals(10): requests_total{code="200",job="web"} has value 7`,
		},
		{name: "not equals", selector: `queue_depth{queue="jobs"}`, matcher: expect.NotEquals(4)},
		{
			name: "not equals fails", selector: `queue_depth{queue="jobs"}`, matcher: expect.NotEquals(5),
			want: `queue_depth{queue="jobs"} NotEquals(5): queue_depth{queue="jobs"} has value 5`,
		},
		{name: "greater than", selector: `requests_total{code="200"}`, matcher: expect.GreaterThan(6)},
		{
			name: "greater than is strict", selector: `queue_depth{queue="jobs"}`, matcher: expect.GreaterThan(5),
			want: `queue_depth{queue="jobs"} GreaterThan(5): queue_depth{queue="jobs"} has value 5`,
		},
		{name: "less than", selector: `queue_depth`, matcher: expect.LessThan(6)},
		{
			name: "less than is strict", selector: `queue_depth`, matcher: expect.LessThan(5),
			want: `queue_depth LessThan(5): queue_depth{queue="jobs"} has value 5`,
		},
		{name: "in delta", selector: `legacy_value`, matcher: expect.InDelta(2.4, 0.2)},
		// 2.5, 2 and 0.5 are exact in float64, so the bound is hit exactly.
		{name: "in delta includes the bound", selector: `legacy_value`, matcher: expect.InDelta(2, 0.5)},
		{
			name: "in delta just outside the bound", selector: `legacy_value`, matcher: expect.InDelta(2, 0.25),
			want: `legacy_value InDelta(2, 0.25): legacy_value has value 2.5`,
		},
		{
			name: "in delta fails", selector: `legacy_value`, matcher: expect.InDelta(2, 0.1),
			want: `legacy_value InDelta(2, 0.1): legacy_value has value 2.5`,
		},
		{name: "exists", selector: `queue_depth{queue="mail"}`, matcher: expect.Exists()},
		{name: "exists regex", selector: `requests_total{code=~"5.."}`, matcher: expect.Exists()},
		{
			name: "exists fails with nearest", selector: `queue_depth{queue="db"}`, matcher: expect.Exists(),
			want: `queue_depth{queue="db"} Exists(): no series matched; nearest: queue_depth{queue="jobs"}; queue_depth{queue="mail"}`,
		},
		{name: "not exists", selector: `requests_total{code="404"}`, matcher: expect.NotExists()},
		{name: "not exists unknown metric", selector: `missing_total`, matcher: expect.NotExists()},
		{
			name: "not exists fails", selector: `requests_total{code="500"}`, matcher: expect.NotExists(),
			want: `requests_total{code="500"} NotExists(): found requests_total{code="500",job="api"}`,
		},
		{
			name: "not exists lists at most three", selector: `requests_total`, matcher: expect.NotExists(),
			want: `requests_total NotExists(): found requests_total{code="200",job="api"}; requests_total{code="200",job="web"}; requests_total{code="500",job="api"}`,
		},
		{name: "histogram count", selector: `latency_seconds`, matcher: expect.HistogramCount(expect.Equals(3))},
		{name: "histogram sum", selector: `latency_seconds`, matcher: expect.HistogramSum(expect.InDelta(4, 1e-9))},
		{name: "summary count", selector: `rpc_seconds`, matcher: expect.HistogramCount(expect.GreaterThan(2))},
		{name: "summary sum", selector: `rpc_seconds`, matcher: expect.HistogramSum(expect.Equals(6))},
		{name: "native histogram count", selector: `native_seconds`, matcher: expect.HistogramCount(expect.Equals(3))},
		{name: "native histogram sum", selector: `native_seconds`, matcher: expect.HistogramSum(expect.Equals(6))},
		{
			name: "histogram count fails", selector: `latency_seconds`, matcher: expect.HistogramCount(expect.Equals(4)),
			want: `latency_seconds HistogramCount(Equals(4)): latency_seconds has value 3`,
		},
		{
			name: "histogram count on counter", selector: `queue_depth{queue="jobs"}`, matcher: expect.HistogramCount(expect.Equals(1)),
			want: `queue_depth{queue="jobs"} HistogramCount(Equals(1)): queue_depth{queue="jobs"} is a gauge, not a histogram or summary`,
		},
		{
			name: "value on histogram", selector: `latency_seconds`, matcher: expect.Equals(3),
			want: `latency_seconds Equals(3): latency_seconds is a histogram without a single value, use HistogramCount or HistogramSum`,
		},
		{
			name: "value on absent series", selector: `missing_total`, matcher: expect.Equals(0),
			want: `missing_total Equals(0): no series matched; no series with a matching metric name exists`,
		},
		{
			name: "zero value matcher", selector: `queue_depth`, matcher: expect.ValueMatcher{},
			want: `queue_depth : matcher was not created by a constructor`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := expect.For(reg).Metric(tc.selector, tc.matcher).Check()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected an error containing %q, got none", tc.want)
			}
			if got := err.Error(); !strings.Contains(got, tc.want) {
				t.Fatalf("error does not contain %q:\n%s", tc.want, got)
			}
		})
	}
}

func TestHistogramCountFloat(t *testing.T) {
	// Float histograms, as produced by the native histogram data model, carry
	// their count in SampleCountFloat and leave SampleCount unset.
	g := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
		return []*dto.MetricFamily{{
			Name: new("float_seconds"),
			Help: new("Float."),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{
				SampleCountFloat: new(2.5),
				SampleSum:        proto.Float64(7),
			}}},
		}}, nil
	})

	if err := expect.For(g).Metric(`float_seconds`, expect.HistogramCount(expect.Equals(2.5))).Check(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	err := expect.For(g).Metric(`float_seconds`, expect.HistogramCount(expect.Equals(0))).Check()
	if err == nil || !strings.Contains(err.Error(), "has value 2.5") {
		t.Fatalf("expected a failure reporting 2.5, got %v", err)
	}
}
