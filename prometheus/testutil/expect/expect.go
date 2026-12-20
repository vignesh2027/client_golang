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

package expect

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/client_golang/prometheus"
)

// Expectations is a set of conditions on the metrics of one Gatherer. Create
// it with For and add conditions with Metric.
//
// Building an Expectations is not safe for concurrent use. Once built, Check,
// Eventually and Require do not modify it and may be called concurrently, as
// long as the Gatherer and the Matchers are safe for concurrent use.
type Expectations struct {
	g     prometheus.Gatherer
	items []expectation
	// invalid collects selector errors found by Metric. They are reported on
	// evaluation, which keeps the call chain free of error handling.
	invalid []error
}

type expectation struct {
	sel     *selector
	matcher Matcher
}

// For starts an expectation set on the metrics returned by g, for example a
// *prometheus.Registry.
func For(g prometheus.Gatherer) *Expectations {
	return &Expectations{g: g}
}

// Metric adds the condition that the series selected by selector satisfy m.
//
// The selector uses PromQL syntax with the =, !=, =~ and !~ operators, for
// example `queue_depth{queue="jobs"}`. Label values are quoted with double
// quotes or backticks, and regular expressions are fully anchored. A selector
// that cannot be parsed makes every evaluation fail, it does not panic.
//
// It returns e to allow chaining.
func (e *Expectations) Metric(selector string, m Matcher) *Expectations {
	if m == nil {
		e.invalid = append(e.invalid, fmt.Errorf("selector %q: nil Matcher", selector))
		return e
	}
	sel, err := parseSelector(selector)
	if err != nil {
		e.invalid = append(e.invalid, err)
		return e
	}
	e.items = append(e.items, expectation{sel: sel, matcher: m})
	return e
}

// configError reports mistakes in the expectation set itself. They never go
// away by polling.
func (e *Expectations) configError() error {
	if e.g == nil {
		return errors.New("expect: nil Gatherer")
	}
	if len(e.invalid) > 0 {
		return fmt.Errorf("expect: %w", errors.Join(e.invalid...))
	}
	if len(e.items) == 0 {
		return errors.New("expect: no expectations defined, call Metric first")
	}
	return nil
}

// Check gathers the metrics once and evaluates every expectation against that
// snapshot. It returns nil if all hold. Otherwise the error lists each failed
// expectation with its selector, its condition and the reason. If nothing
// matched, the reason also names the nearest series with the same metric name.
//
// A Gather error is returned as a failure even if it came with partial
// results.
func (e *Expectations) Check() error {
	if err := e.configError(); err != nil {
		return err
	}
	return e.check()
}

func (e *Expectations) check() error {
	mfs, err := e.g.Gather()
	if err != nil {
		return fmt.Errorf("expect: gathering metrics: %w", err)
	}
	var failed []string
	for _, it := range e.items {
		if reason := it.evaluate(mfs); reason != "" {
			failed = append(failed, fmt.Sprintf("%s %s: %s", it.sel, it.matcher, reason))
		}
	}
	if len(failed) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d of %d metric expectations failed:", len(failed), len(e.items))
	for _, f := range failed {
		b.WriteString("\n  - ")
		b.WriteString(f)
	}
	return errors.New(b.String())
}

// evaluate returns the empty string if the expectation holds, and the reason
// it does not otherwise.
func (it expectation) evaluate(mfs []*dto.MetricFamily) string {
	var selected, sameName []Series
	for _, mf := range mfs {
		if !it.sel.matchesName(mf.GetName()) {
			continue
		}
		for _, m := range mf.GetMetric() {
			s := Series{Name: mf.GetName(), Labels: make(map[string]string, len(m.GetLabel())), Type: mf.GetType(), Metric: m}
			for _, lp := range m.GetLabel() {
				s.Labels[lp.GetName()] = lp.GetValue()
			}
			if it.sel.matchesLabels(s.Labels) {
				selected = append(selected, s)
			} else {
				sameName = append(sameName, s)
			}
		}
	}
	err := it.matcher.Match(selected)
	if err == nil {
		return ""
	}
	reason := err.Error()
	if len(selected) > 0 {
		return reason
	}
	if len(sameName) == 0 {
		return reason + "; no series with a matching metric name exists"
	}
	near := it.sel.nearest(sameName, maxListed)
	return reason + "; nearest: " + listSeries(near)
}

// Eventually evaluates the expectations like Check, and again every interval
// until they all hold or timeout has passed. Every attempt gathers fresh
// metrics. It returns nil as soon as an attempt succeeds. On timeout it
// returns the failures of the last attempt, which is made at the deadline.
//
// Mistakes in the expectation set, such as an invalid selector, are returned
// right away without polling.
//
// Eventually blocks until the expectations hold or the timeout has passed and
// cannot be cancelled earlier.
func (e *Expectations) Eventually(timeout, interval time.Duration) error {
	if err := e.configError(); err != nil {
		return err
	}
	if interval <= 0 {
		return fmt.Errorf("expect: interval must be positive, got %s", interval)
	}
	deadline := time.Now().Add(timeout)
	for {
		err := e.check()
		if err == nil {
			return nil
		}
		wait := min(interval, time.Until(deadline))
		if wait <= 0 {
			return fmt.Errorf("not met within %s: %w", timeout, err)
		}
		time.Sleep(wait)
	}
}

// Require is like Check but stops the test with t.Fatal on failure.
func (e *Expectations) Require(t testing.TB) {
	t.Helper()
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
