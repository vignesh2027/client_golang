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
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil/expect"
)

func TestCheckReportsEveryFailure(t *testing.T) {
	reg := newFixture(t)

	err := expect.For(reg).
		Metric(`requests_total{job="api",code="200"}`, expect.Equals(10)).
		Metric(`requests_total{job="api",code="500"}`, expect.Equals(0)).
		Metric(`queue_depth{queue="db"}`, expect.Exists()).
		Metric(`queue_depth{queue="mail"}`, expect.NotExists()).
		Metric(`unknown_total`, expect.Exists()).
		Metric(`latency_seconds`, expect.HistogramCount(expect.Equals(3))).
		Check()
	if err == nil {
		t.Fatal("expected an error")
	}

	const want = `4 of 6 metric expectations failed:
  - requests_total{job="api",code="500"} Equals(0): requests_total{code="500",job="api"} has value 3
  - queue_depth{queue="db"} Exists(): no series matched; nearest: queue_depth{queue="jobs"}; queue_depth{queue="mail"}
  - queue_depth{queue="mail"} NotExists(): found queue_depth{queue="mail"}
  - unknown_total Exists(): no series matched; no series with a matching metric name exists`
	if got := err.Error(); got != want {
		t.Fatalf("unexpected error message.\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestCheckNearestSeriesRanking(t *testing.T) {
	reg := newFixture(t)

	// The series that satisfy more label matchers come first, and at most
	// three are shown.
	err := expect.For(reg).Metric(`requests_total{job="web",code="500"}`, expect.Exists()).Check()
	const want = `1 of 1 metric expectations failed:
  - requests_total{job="web",code="500"} Exists(): no series matched; nearest: requests_total{code="200",job="web"}; requests_total{code="500",job="api"}; requests_total{code="200",job="api"}`
	if err == nil || err.Error() != want {
		t.Fatalf("unexpected error message.\ngot:\n%v\nwant:\n%s", err, want)
	}
}

func TestCheckAbsentSemantics(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	vec := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evictions_total", Help: "Evictions."}, []string{"reason"})
	reg.MustRegister(vec)

	// A vector without children exposes nothing, so the family is absent.
	if err := expect.For(reg).Metric(`evictions_total`, expect.NotExists()).Check(); err != nil {
		t.Fatalf("empty vector must count as absent: %v", err)
	}
	if err := expect.For(reg).Metric(`evictions_total`, expect.Exists()).Check(); err == nil {
		t.Fatal("empty vector must not count as present")
	}

	// Present and absent expectations can be mixed in one set.
	vec.WithLabelValues("ttl").Inc()
	err := expect.For(reg).
		Metric(`evictions_total{reason="ttl"}`, expect.Equals(1)).
		Metric(`evictions_total{reason="size"}`, expect.NotExists()).
		Check()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// A series that exists with a zero value is present.
	vec.WithLabelValues("size")
	err = expect.For(reg).Metric(`evictions_total{reason="size"}`, expect.NotExists()).Check()
	if err == nil {
		t.Fatal("a zero valued series must count as present")
	}
}

func TestConfigErrors(t *testing.T) {
	reg := newFixture(t)

	for _, tc := range []struct {
		name string
		e    *expect.Expectations
		want string
	}{
		{name: "nil gatherer", e: expect.For(nil).Metric(`up`, expect.Exists()), want: "nil Gatherer"},
		{name: "no expectations", e: expect.For(reg), want: "no expectations defined"},
		{name: "invalid selector", e: expect.For(reg).Metric(`up{`, expect.Exists()), want: `invalid selector "up{"`},
		{name: "nil matcher", e: expect.For(reg).Metric(`up`, nil), want: "nil Matcher"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for name, run := range map[string]func() error{
				"Check":      tc.e.Check,
				"Eventually": func() error { return tc.e.Eventually(time.Hour, time.Millisecond) },
			} {
				start := time.Now()
				err := run()
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("%s: expected an error containing %q, got %v", name, tc.want, err)
				}
				if time.Since(start) > time.Minute {
					t.Fatalf("%s: configuration errors must not be polled", name)
				}
			}
		})
	}

	if err := expect.For(reg).Metric(`b{`, expect.Exists()).Metric(`a{`, expect.Exists()).Check(); err == nil ||
		!strings.Contains(err.Error(), `"b{"`) || !strings.Contains(err.Error(), `"a{"`) {
		t.Fatalf("expected both selector errors, got %v", err)
	}

	err := expect.For(reg).Metric(`up`, expect.Exists()).Eventually(time.Second, 0)
	if err == nil || !strings.Contains(err.Error(), "interval must be positive") {
		t.Fatalf("expected an interval error, got %v", err)
	}
}

type failingGatherer struct{ err error }

func (g failingGatherer) Gather() ([]*dto.MetricFamily, error) { return nil, g.err }

func TestGatherError(t *testing.T) {
	boom := errors.New("boom")
	err := expect.For(failingGatherer{boom}).Metric(`up`, expect.NotExists()).Check()
	if !errors.Is(err, boom) {
		t.Fatalf("expected the gather error to be wrapped, got %v", err)
	}
}

// customMatcher checks that the Matcher interface is usable from outside.
type customMatcher struct{ gotSeries atomic.Int64 }

func (*customMatcher) String() string { return "Custom()" }

func (c *customMatcher) Match(series []expect.Series) error {
	c.gotSeries.Store(int64(len(series)))
	for _, s := range series {
		if s.Labels["job"] != "api" {
			return errors.New("job is not api for " + s.String())
		}
	}
	return nil
}

func TestCustomMatcher(t *testing.T) {
	reg := newFixture(t)

	m := &customMatcher{}
	if err := expect.For(reg).Metric(`requests_total{job="api"}`, m).Check(); err != nil {
		t.Fatal(err)
	}
	if got := m.gotSeries.Load(); got != 2 {
		t.Fatalf("matcher got %d series, want 2", got)
	}

	err := expect.For(reg).Metric(`requests_total`, m).Check()
	want := `1 of 1 metric expectations failed:
  - requests_total Custom(): job is not api for requests_total{code="200",job="web"}`
	if err == nil || err.Error() != want {
		t.Fatalf("unexpected error message.\ngot:\n%v\nwant:\n%s", err, want)
	}
}

func TestEventually(t *testing.T) {
	t.Run("succeeds once a goroutine changes the metric", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: "jobs_done_total", Help: "Jobs."})
		reg.MustRegister(c)

		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 5 {
				time.Sleep(2 * time.Millisecond)
				c.Inc()
			}
		}()
		defer func() { <-done }()

		err := expect.For(reg).Metric(`jobs_done_total`, expect.GreaterThan(4)).Eventually(10*time.Second, time.Millisecond)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("each attempt gathers again", func(t *testing.T) {
		var gathers atomic.Int64
		g := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
			n := gathers.Add(1)
			typ := dto.MetricType_GAUGE
			return []*dto.MetricFamily{{
				Name:   new("level"),
				Type:   &typ,
				Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: new(float64(n))}}},
			}}, nil
		})
		if err := expect.For(g).Metric(`level`, expect.Equals(3)).Eventually(10*time.Second, time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if got := gathers.Load(); got != 3 {
			t.Fatalf("gathered %d times, want 3", got)
		}
	})

	t.Run("a series that disappears can be awaited", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "conns", Help: "Conns."}, []string{"peer"})
		reg.MustRegister(g)
		g.WithLabelValues("a").Set(1)
		go func() {
			time.Sleep(5 * time.Millisecond)
			g.DeleteLabelValues("a")
		}()
		if err := expect.For(reg).Metric(`conns{peer="a"}`, expect.NotExists()).Eventually(10*time.Second, time.Millisecond); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("times out with the last failure", func(t *testing.T) {
		reg := newFixture(t)
		start := time.Now()
		err := expect.For(reg).Metric(`queue_depth{queue="jobs"}`, expect.Equals(99)).Eventually(30*time.Millisecond, 5*time.Millisecond)
		if time.Since(start) < 30*time.Millisecond {
			t.Fatal("returned before the timeout")
		}
		want := `not met within 30ms: 1 of 1 metric expectations failed:
  - queue_depth{queue="jobs"} Equals(99): queue_depth{queue="jobs"} has value 5`
		if err == nil || err.Error() != want {
			t.Fatalf("unexpected error message.\ngot:\n%v\nwant:\n%s", err, want)
		}
	})

	t.Run("zero timeout checks once", func(t *testing.T) {
		var gathers atomic.Int64
		g := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
			gathers.Add(1)
			return nil, nil
		})
		if err := expect.For(g).Metric(`up`, expect.Exists()).Eventually(0, time.Millisecond); err == nil {
			t.Fatal("expected an error")
		}
		if got := gathers.Load(); got != 1 {
			t.Fatalf("gathered %d times, want 1", got)
		}
	})

	t.Run("recovers from a gather error", func(t *testing.T) {
		var gathers atomic.Int64
		g := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
			if gathers.Add(1) < 3 {
				return nil, errors.New("not ready")
			}
			return nil, nil
		})
		if err := expect.For(g).Metric(`up`, expect.NotExists()).Eventually(10*time.Second, time.Millisecond); err != nil {
			t.Fatal(err)
		}
	})
}

// recorder is a testing.TB that records Fatal instead of stopping the test.
type recorder struct {
	testing.TB
	failed bool
	msg    string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatal(args ...any) {
	r.failed = true
	r.msg = args[0].(error).Error()
}

func TestRequire(t *testing.T) {
	reg := newFixture(t)

	ok := &recorder{}
	expect.For(reg).Metric(`queue_depth{queue="jobs"}`, expect.Equals(5)).Require(ok)
	if ok.failed {
		t.Fatalf("unexpected failure: %s", ok.msg)
	}

	bad := &recorder{}
	expect.For(reg).Metric(`queue_depth{queue="jobs"}`, expect.Equals(6)).Require(bad)
	if !bad.failed || !strings.Contains(bad.msg, "has value 5") {
		t.Fatalf("expected a failure naming the value, got failed=%v msg=%q", bad.failed, bad.msg)
	}
}
