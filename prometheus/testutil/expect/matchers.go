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
	"math"
	"sort"
	"strconv"
	"strings"

	dto "github.com/prometheus/client_model/go"
)

// maxListed is how many series are spelled out in a failure message before
// the rest is summarized.
const maxListed = 3

// Series is one gathered time series as seen by a Matcher.
//
// A Series is a read-only view of the data returned by the Gatherer. Matchers
// must not modify the Labels map or the Metric.
type Series struct {
	// Name is the name of the metric family.
	Name string
	// Labels are the label pairs of the series, without the metric name.
	Labels map[string]string
	// Type is the type of the metric family.
	Type dto.MetricType
	// Metric is the underlying gathered metric.
	Metric *dto.Metric
}

// Value returns the single sample value of a counter, gauge or untyped series.
// The boolean is false for summaries and histograms, which have no single
// value. See HistogramCount and HistogramSum for those.
func (s Series) Value() (float64, bool) {
	switch s.Type {
	case dto.MetricType_COUNTER:
		return s.Metric.GetCounter().GetValue(), true
	case dto.MetricType_GAUGE:
		return s.Metric.GetGauge().GetValue(), true
	case dto.MetricType_UNTYPED:
		return s.Metric.GetUntyped().GetValue(), true
	default:
		return 0, false
	}
}

// String formats the series like a selector, with the labels sorted by name.
func (s Series) String() string {
	if len(s.Labels) == 0 {
		return s.Name
	}
	names := make([]string, 0, len(s.Labels))
	for n := range s.Labels {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString(s.Name)
	b.WriteByte('{')
	for i, n := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(formatLabelName(n))
		b.WriteByte('=')
		b.WriteString(strconv.Quote(s.Labels[n]))
	}
	b.WriteByte('}')
	return b.String()
}

// Matcher is a condition on the set of series picked by a selector.
//
// Match is called once per evaluation with every series that matched the
// selector, which may be none, and returns nil if the condition holds. The
// returned error should explain the failure in one line and should not repeat
// the selector. Implementations must be safe for concurrent use, because the
// same Matcher is called again on every poll of Eventually.
type Matcher interface {
	// String describes the condition, for example "Equals(1)".
	String() string
	// Match checks the condition against the selected series.
	Match(series []Series) error
}

// Exists matches if at least one series was selected.
func Exists() Matcher { return existsMatcher{} }

// NotExists matches if no series was selected. It is the way to assert that a
// metric, or one label combination of it, is absent.
func NotExists() Matcher { return notExistsMatcher{} }

type existsMatcher struct{}

func (existsMatcher) String() string { return "Exists()" }

func (existsMatcher) Match(series []Series) error {
	if len(series) == 0 {
		return errNoSeries
	}
	return nil
}

type notExistsMatcher struct{}

func (notExistsMatcher) String() string { return "NotExists()" }

func (notExistsMatcher) Match(series []Series) error {
	if len(series) == 0 {
		return nil
	}
	return fmt.Errorf("found %s", listSeries(series))
}

var errNoSeries = errors.New("no series matched")

// ValueMatcher is a condition on a single float64, created by Equals,
// NotEquals, GreaterThan, LessThan or InDelta. It is a Matcher for counter,
// gauge and untyped series, and it can be passed to HistogramCount and
// HistogramSum to put the same condition on those values. The zero value is
// not usable.
type ValueMatcher struct {
	desc string
	ok   func(float64) bool
}

// Equals matches if every selected series has exactly the given value. NaN is
// equal to NaN. Use InDelta to compare computed floating point values.
func Equals(want float64) ValueMatcher {
	return ValueMatcher{
		desc: "Equals(" + formatFloat(want) + ")",
		ok:   func(got float64) bool { return got == want || (math.IsNaN(got) && math.IsNaN(want)) },
	}
}

// NotEquals matches if no selected series has the given value. It fails if no
// series is selected, use NotExists to assert absence.
func NotEquals(want float64) ValueMatcher {
	eq := Equals(want).ok
	return ValueMatcher{
		desc: "NotEquals(" + formatFloat(want) + ")",
		ok:   func(got float64) bool { return !eq(got) },
	}
}

// GreaterThan matches if every selected series has a value above the bound.
func GreaterThan(bound float64) ValueMatcher {
	return ValueMatcher{
		desc: "GreaterThan(" + formatFloat(bound) + ")",
		ok:   func(got float64) bool { return got > bound },
	}
}

// LessThan matches if every selected series has a value below the bound.
func LessThan(bound float64) ValueMatcher {
	return ValueMatcher{
		desc: "LessThan(" + formatFloat(bound) + ")",
		ok:   func(got float64) bool { return got < bound },
	}
}

// InDelta matches if every selected series has a value that differs from want
// by at most delta.
func InDelta(want, delta float64) ValueMatcher {
	return ValueMatcher{
		desc: "InDelta(" + formatFloat(want) + ", " + formatFloat(delta) + ")",
		ok: func(got float64) bool {
			if got == want || (math.IsNaN(got) && math.IsNaN(want)) {
				return true
			}
			return math.Abs(got-want) <= delta
		},
	}
}

// String describes the condition.
func (v ValueMatcher) String() string { return v.desc }

// Match checks that at least one series was selected and that all of them
// are counters, gauges or untyped metrics whose value satisfies the condition.
// Series that fail are listed with their actual value.
func (v ValueMatcher) Match(series []Series) error {
	return v.matchEach(series, func(s Series) (float64, error) {
		got, ok := s.Value()
		if !ok {
			return 0, fmt.Errorf("is a %s without a single value, use HistogramCount or HistogramSum", metricTypeName(s.Type))
		}
		return got, nil
	})
}

func (v ValueMatcher) matchEach(series []Series, value func(Series) (float64, error)) error {
	if v.ok == nil {
		return errors.New("matcher was not created by a constructor")
	}
	if len(series) == 0 {
		return errNoSeries
	}
	failed := make([]string, 0, len(series))
	for _, s := range series {
		got, err := value(s)
		switch {
		case err != nil:
			failed = append(failed, s.String()+" "+err.Error())
		case !v.ok(got):
			failed = append(failed, s.String()+" has value "+formatFloat(got))
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return errors.New(summarize(failed))
}

type histogramMatcher struct {
	what string
	cond ValueMatcher
	get  func(*dto.Metric) (float64, bool)
}

// HistogramCount applies the condition to the number of observations of every
// selected histogram or summary. This works for classic and native
// histograms.
func HistogramCount(cond ValueMatcher) Matcher {
	return histogramMatcher{what: "HistogramCount", cond: cond, get: func(m *dto.Metric) (float64, bool) {
		switch {
		case m.GetHistogram() != nil:
			h := m.GetHistogram()
			if h.SampleCountFloat != nil {
				return h.GetSampleCountFloat(), true
			}
			return float64(h.GetSampleCount()), true
		case m.GetSummary() != nil:
			return float64(m.GetSummary().GetSampleCount()), true
		}
		return 0, false
	}}
}

// HistogramSum applies the condition to the sum of the observations of every
// selected histogram or summary. This works for classic and native
// histograms.
func HistogramSum(cond ValueMatcher) Matcher {
	return histogramMatcher{what: "HistogramSum", cond: cond, get: func(m *dto.Metric) (float64, bool) {
		switch {
		case m.GetHistogram() != nil:
			return m.GetHistogram().GetSampleSum(), true
		case m.GetSummary() != nil:
			return m.GetSummary().GetSampleSum(), true
		}
		return 0, false
	}}
}

func (h histogramMatcher) String() string { return h.what + "(" + h.cond.String() + ")" }

func (h histogramMatcher) Match(series []Series) error {
	return h.cond.matchEach(series, func(s Series) (float64, error) {
		got, ok := h.get(s.Metric)
		if !ok {
			return 0, fmt.Errorf("is a %s, not a histogram or summary", metricTypeName(s.Type))
		}
		return got, nil
	})
}

func metricTypeName(t dto.MetricType) string {
	return strings.ToLower(t.String())
}

func formatFloat(f float64) string {
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// listSeries formats series for a failure message, in the given order.
func listSeries(series []Series) string {
	texts := make([]string, len(series))
	for i, s := range series {
		texts[i] = s.String()
	}
	return summarize(texts)
}

// summarize joins at most maxListed items and counts the rest.
func summarize(items []string) string {
	if len(items) <= maxListed {
		return strings.Join(items, "; ")
	}
	return fmt.Sprintf("%s; and %d more", strings.Join(items[:maxListed], "; "), len(items)-maxListed)
}
