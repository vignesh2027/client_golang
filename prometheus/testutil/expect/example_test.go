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
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil/expect"
)

// This example shows the assertions a test of a cache typically needs. It
// checks that a series is present with the right value and that another one
// was not created, which testutil.GatherAndCompare cannot express without
// listing the complete expected output.
func Example() {
	reg := prometheus.NewRegistry()
	evictions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cache_evictions_total",
		Help: "Number of evicted entries.",
	}, []string{"reason"})
	reg.MustRegister(evictions)

	// Code under test.
	evictions.WithLabelValues("ttl").Add(2)

	err := expect.For(reg).
		Metric(`cache_evictions_total{reason="ttl"}`, expect.Equals(2)).
		Metric(`cache_evictions_total{reason="size"}`, expect.NotExists()).
		Check()
	fmt.Println(err)
	// Output: <nil>
}

// A failed Check lists every expectation that does not hold, including the
// closest series that exist.
func ExampleExpectations_Check() {
	reg := prometheus.NewRegistry()
	queue := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "queue_depth",
		Help: "Items waiting in the queue.",
	}, []string{"queue"})
	reg.MustRegister(queue)
	queue.WithLabelValues("jobs").Set(12)

	err := expect.For(reg).
		Metric(`queue_depth{queue="jobs"}`, expect.LessThan(10)).
		Metric(`queue_depth{queue="mail"}`, expect.Exists()).
		Check()
	fmt.Println(err)
	// Output:
	// 2 of 2 metric expectations failed:
	//   - queue_depth{queue="jobs"} LessThan(10): queue_depth{queue="jobs"} has value 12
	//   - queue_depth{queue="mail"} Exists(): no series matched; nearest: queue_depth{queue="jobs"}
}

// Eventually polls until the expectations hold, which suits metrics that are
// updated by background goroutines.
func ExampleExpectations_Eventually() {
	reg := prometheus.NewRegistry()
	processed := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "processed_total",
		Help: "Processed items.",
	})
	reg.MustRegister(processed)

	go func() {
		for range 3 {
			processed.Inc()
		}
	}()

	err := expect.For(reg).
		Metric(`processed_total`, expect.Equals(3)).
		Eventually(5*time.Second, 10*time.Millisecond)
	fmt.Println(err)
	// Output: <nil>
}

// Regular expressions select several series at once, and the condition then
// has to hold for each of them.
func ExampleHistogramCount() {
	reg := prometheus.NewRegistry()
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "request_seconds",
		Help:    "Request latency.",
		Buckets: []float64{0.1, 1},
	}, []string{"handler"})
	reg.MustRegister(latency)
	latency.WithLabelValues("get").Observe(0.05)
	latency.WithLabelValues("put").Observe(0.5)
	latency.WithLabelValues("put").Observe(2)

	err := expect.For(reg).
		Metric(`request_seconds{handler=~"get|put"}`, expect.HistogramCount(expect.GreaterThan(0))).
		Metric(`request_seconds{handler="put"}`, expect.HistogramSum(expect.InDelta(2.5, 1e-9))).
		Check()
	fmt.Println(err)
	// Output: <nil>
}
