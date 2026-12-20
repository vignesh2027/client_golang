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
	"bytes"
	"context"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/exemplar"
)

// fixedExtractor always yields the given labels and counts its calls.
func fixedExtractor(calls *atomic.Int64, labels prometheus.Labels) exemplar.Extractor {
	return func(context.Context) (prometheus.Labels, bool) {
		calls.Add(1)
		return labels, true
	}
}

// recObserver is an Observer with exemplar support that records its calls.
type recObserver struct {
	values    []float64
	exemplars []prometheus.Labels
}

func (o *recObserver) Observe(v float64) { o.values = append(o.values, v) }

func (o *recObserver) ObserveWithExemplar(v float64, l prometheus.Labels) {
	o.values = append(o.values, v)
	o.exemplars = append(o.exemplars, l)
}

// plainObserver hides everything but Observe, like a user-defined Observer.
type plainObserver struct{ values []float64 }

func (o *plainObserver) Observe(v float64) { o.values = append(o.values, v) }

// recCounter is a Counter with exemplar support that records its calls.
type recCounter struct {
	prometheus.Counter
	adds, incs int
	sum        float64
	exemplars  []prometheus.Labels
}

func (c *recCounter) Add(v float64) { c.adds++; c.sum += v }
func (c *recCounter) Inc()          { c.incs++; c.sum++ }

func (c *recCounter) AddWithExemplar(v float64, l prometheus.Labels) {
	c.sum += v
	c.exemplars = append(c.exemplars, l)
}

// plainCounter hides the ExemplarAdder method of the wrapped Counter.
type plainCounter struct{ prometheus.Counter }

func TestObserveLabelHandling(t *testing.T) {
	valid := prometheus.Labels{"trace_id": "abc", "span_id": "def"}
	atLimit := prometheus.Labels{"k": strings.Repeat("é", prometheus.ExemplarMaxRunes-1)}
	overLimit := prometheus.Labels{"k": strings.Repeat("é", prometheus.ExemplarMaxRunes)}

	for _, tc := range []struct {
		name         string
		ex           exemplar.Extractor
		wantExemplar bool
	}{
		{name: "nil extractor", ex: nil},
		{name: "extractor says no", ex: func(context.Context) (prometheus.Labels, bool) { return valid, false }},
		{name: "nil labels", ex: func(context.Context) (prometheus.Labels, bool) { return nil, true }},
		{name: "empty labels", ex: func(context.Context) (prometheus.Labels, bool) { return prometheus.Labels{}, true }},
		{name: "valid labels", ex: func(context.Context) (prometheus.Labels, bool) { return valid, true }, wantExemplar: true},
		{name: "exactly at the rune limit", ex: func(context.Context) (prometheus.Labels, bool) { return atLimit, true }, wantExemplar: true},
		{name: "over the rune limit", ex: func(context.Context) (prometheus.Labels, bool) { return overLimit, true }},
		{name: "invalid label name", ex: func(context.Context) (prometheus.Labels, bool) { return prometheus.Labels{"": "x"}, true }},
		{name: "reserved label name", ex: func(context.Context) (prometheus.Labels, bool) { return prometheus.Labels{"__name__": "x"}, true }},
		{name: "invalid UTF-8 value", ex: func(context.Context) (prometheus.Labels, bool) { return prometheus.Labels{"k": "\xff"}, true }},
		{name: "one bad label among good ones", ex: func(context.Context) (prometheus.Labels, bool) {
			return prometheus.Labels{"trace_id": "abc", "__x": "y"}, true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var o recObserver
			exemplar.Observe(context.Background(), &o, 1.5, tc.ex)
			equal(t, []float64{1.5}, o.values)
			equal(t, tc.wantExemplar, len(o.exemplars) == 1)

			var c recCounter
			exemplar.Add(context.Background(), &c, 2, tc.ex)
			equal(t, 2.0, c.sum)
			equal(t, tc.wantExemplar, len(c.exemplars) == 1)
			equal(t, !tc.wantExemplar, c.adds == 1)

			var ic recCounter
			exemplar.Inc(context.Background(), &ic, tc.ex)
			equal(t, 1.0, ic.sum)
			equal(t, tc.wantExemplar, len(ic.exemplars) == 1)
			equal(t, !tc.wantExemplar, ic.incs == 1)
		})
	}
}

func TestHelpersPassTheLabelsAndValue(t *testing.T) {
	var calls atomic.Int64
	labels := prometheus.Labels{"trace_id": "abc"}
	ex := fixedExtractor(&calls, labels)

	var o recObserver
	exemplar.Observe(context.Background(), &o, 3, ex)
	equal(t, []prometheus.Labels{labels}, o.exemplars)
	equal(t, []float64{3}, o.values)

	var c recCounter
	exemplar.Add(context.Background(), &c, 4, ex)
	exemplar.Inc(context.Background(), &c, ex)
	equal(t, []prometheus.Labels{labels, labels}, c.exemplars)
	equal(t, 5.0, c.sum)
	equal(t, int64(3), calls.Load())
}

func TestUnsupportedMetricsFallBack(t *testing.T) {
	var calls atomic.Int64
	ex := fixedExtractor(&calls, prometheus.Labels{"trace_id": "abc"})

	var po plainObserver
	exemplar.Observe(context.Background(), &po, 1, ex)
	equal(t, []float64{1}, po.values)

	var fv float64
	exemplar.Observe(context.Background(), prometheus.ObserverFunc(func(v float64) { fv = v }), 2, ex)
	equal(t, 2.0, fv)

	s := prometheus.NewSummary(prometheus.SummaryOpts{Name: "s"})
	exemplar.Observe(context.Background(), s, 3, ex)
	equal(t, uint64(1), summaryCount(t, s))

	pc := plainCounter{Counter: prometheus.NewCounter(prometheus.CounterOpts{Name: "c_total"})}
	exemplar.Add(context.Background(), pc, 5, ex)
	exemplar.Inc(context.Background(), pc, ex)
	equal(t, 6.0, counterValue(t, pc))

	equal(t, int64(0), calls.Load(), "the extractor must not run if the metric cannot take an exemplar")
}

func TestNegativeCounterAddStillPanics(t *testing.T) {
	ex := exemplar.NewTraceExtractor(infoOf("abc", "", true))
	for name, c := range map[string]prometheus.Counter{
		"real counter":  prometheus.NewCounter(prometheus.CounterOpts{Name: "a_total"}),
		"plain counter": plainCounter{Counter: prometheus.NewCounter(prometheus.CounterOpts{Name: "b_total"})},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected a panic for a negative Add")
				}
			}()
			exemplar.Add(context.Background(), c, -1, ex)
		})
	}
}

func TestRealMetrics(t *testing.T) {
	ex := exemplar.NewTraceExtractor(infoOf("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7", true))
	bad := func(context.Context) (prometheus.Labels, bool) {
		return prometheus.Labels{"__bad": "x"}, true
	}
	ctx := context.Background()

	reg := prometheus.NewPedanticRegistry()
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "h_seconds", Buckets: []float64{1, 10}})
	hv := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hv_seconds", Buckets: []float64{1, 10}}, []string{"l"})
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "c_total"})
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cv_total"}, []string{"l"})
	reg.MustRegister(h, hv, c, cv)

	exemplar.Observe(ctx, h, 0.5, ex)
	exemplar.Observe(ctx, hv.WithLabelValues("a"), 5, ex)
	exemplar.Observe(ctx, hv.WithLabelValues("b"), 5, bad) // Must not panic.
	exemplar.Add(ctx, c, 2, ex)
	exemplar.Inc(ctx, c, bad) // Must not panic.
	exemplar.Add(ctx, cv.WithLabelValues("a"), 3, ex)
	exemplar.Inc(ctx, cv.WithLabelValues("b"), bad)

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			if len(m.GetLabel()) > 0 {
				key += "/" + m.GetLabel()[0].GetValue()
			}
			var e *dto.Exemplar
			switch {
			case m.GetCounter() != nil:
				e = m.GetCounter().GetExemplar()
			case m.GetHistogram() != nil:
				for _, b := range m.GetHistogram().GetBucket() {
					if b.GetExemplar() != nil {
						e = b.GetExemplar()
					}
				}
			}
			got[key] = formatExemplar(e)
		}
	}
	const tid = "span_id=00f067aa0ba902b7,trace_id=4bf92f3577b34da6a3ce929d0e0e4736"
	equal(t, map[string]string{
		"h_seconds":    tid,
		"hv_seconds/a": tid,
		"hv_seconds/b": "",
		"c_total":      tid,
		"cv_total/a":   tid,
		"cv_total/b":   "",
	}, got)

	// The rejected exemplars must not have cost an observation.
	equal(t, 1.0, counterValue(t, cv.WithLabelValues("b")))
	equal(t, 3.0, counterValue(t, c))
}

func TestObserveDuration(t *testing.T) {
	ctx := context.Background()
	ex := exemplar.NewTraceExtractor(infoOf("abc", "", true))

	var o recObserver
	d := exemplar.ObserveDuration(ctx, prometheus.NewTimer(&o), ex)
	equal(t, 1, len(o.exemplars))
	equal(t, prometheus.Labels{"trace_id": "abc"}, o.exemplars[0])
	equal(t, d.Seconds(), o.values[0])

	for name, e := range map[string]exemplar.Extractor{
		"nil":       nil,
		"unsampled": exemplar.NewTraceExtractor(infoOf("abc", "", false)),
		"invalid": func(context.Context) (prometheus.Labels, bool) {
			return prometheus.Labels{"__bad": "x"}, true
		},
	} {
		var plain recObserver
		exemplar.ObserveDuration(ctx, prometheus.NewTimer(&plain), e)
		equal(t, 1, len(plain.values), name)
		equal(t, 0, len(plain.exemplars), name)
	}

	var po plainObserver
	exemplar.ObserveDuration(ctx, prometheus.NewTimer(&po), ex)
	equal(t, 1, len(po.values))

	// A Timer without an Observer must not panic.
	exemplar.ObserveDuration(ctx, prometheus.NewTimer(nil), ex)

	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "timed_seconds"})
	time.Sleep(time.Millisecond)
	exemplar.ObserveDuration(ctx, prometheus.NewTimer(h), ex)
	m := &dto.Metric{}
	if err := h.Write(m); err != nil {
		t.Fatal(err)
	}
	equal(t, uint64(1), m.GetHistogram().GetSampleCount())
}

func TestConcurrentUse(t *testing.T) {
	ex := exemplar.NewTraceExtractor(infoOf("abc", "def", true))
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "race_seconds"}, []string{"l"})
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "race_total"})
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(h, c)

	const workers, iterations = 8, 200
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range iterations {
				exemplar.Observe(context.Background(), h.WithLabelValues("a"), float64(i), ex)
				exemplar.Inc(context.Background(), c, ex)
				if i%50 == 0 {
					if _, err := reg.Gather(); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	equal(t, float64(workers*iterations), counterValue(t, c))
}

var openMetricsExemplar = regexp.MustCompile(`(?m)^(\w+)(?:\{[^}]*\})? \S+ # \{(.*)\} (\S+) \S+$`)

func TestGatherRoundTripOpenMetrics(t *testing.T) {
	ex := exemplar.NewTraceparentExtractor(func(context.Context) string {
		return "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	})
	reg := prometheus.NewPedanticRegistry()
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "requests_total", Help: "Requests."})
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "latency_seconds", Help: "Latency.", Buckets: []float64{1}})
	reg.MustRegister(c, h)

	exemplar.Inc(context.Background(), c, ex)
	exemplar.Observe(context.Background(), h, 0.25, ex)

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeOpenMetrics))
	for _, mf := range mfs {
		if err := enc.Encode(mf); err != nil {
			t.Fatal(err)
		}
	}
	if closer, ok := enc.(expfmt.Closer); ok {
		if err := closer.Close(); err != nil {
			t.Fatal(err)
		}
	}

	var got []string
	for _, m := range openMetricsExemplar.FindAllStringSubmatch(buf.String(), -1) {
		got = append(got, m[1]+" "+m[2]+" "+m[3])
	}
	const labels = `span_id="00f067aa0ba902b7",trace_id="4bf92f3577b34da6a3ce929d0e0e4736"`
	equal(t, []string{
		"latency_seconds_bucket " + labels + " 0.25",
		"requests_total " + labels + " 1.0",
	}, got, buf.String())
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	m := &dto.Metric{}
	if err := c.Write(m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func summaryCount(t *testing.T, s prometheus.Summary) uint64 {
	t.Helper()
	m := &dto.Metric{}
	if err := s.Write(m); err != nil {
		t.Fatal(err)
	}
	return m.GetSummary().GetSampleCount()
}

func formatExemplar(e *dto.Exemplar) string {
	if e == nil {
		return ""
	}
	var parts []string
	for _, lp := range e.GetLabel() {
		parts = append(parts, lp.GetName()+"="+lp.GetValue())
	}
	return strings.Join(parts, ",")
}
