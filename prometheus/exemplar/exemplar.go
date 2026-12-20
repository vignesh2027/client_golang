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
	"strings"
	"time"
	"unicode/utf8"

	"github.com/prometheus/common/model"

	"github.com/prometheus/client_golang/prometheus"
)

// reservedLabelPrefix mirrors the prefix that the prometheus package refuses
// in label names.
const reservedLabelPrefix = "__"

// labelsFor runs ex and returns the labels to attach, or nil if the value
// should be recorded without an exemplar. Labels that the metric would reject
// with a panic are treated like no exemplar, because the metric records the
// value before it validates the exemplar and a recovered panic would leave no
// way to tell whether the value was already counted.
func labelsFor(ctx context.Context, ex Extractor) prometheus.Labels {
	if ex == nil {
		return nil
	}
	labels, ok := ex(ctx)
	if !ok || len(labels) == 0 || !validLabels(labels) {
		return nil
	}
	return labels
}

// validLabels reports whether the prometheus package accepts labels as
// exemplar labels. It applies the same rules as the exemplar construction in
// the prometheus package: valid label names without the reserved prefix, valid
// UTF-8 values, and at most prometheus.ExemplarMaxRunes runes in total.
func validLabels(labels prometheus.Labels) bool {
	var runes int
	for name, value := range labels {
		if !model.UTF8Validation.IsValidLabelName(name) || strings.HasPrefix(name, reservedLabelPrefix) {
			return false
		}
		if !utf8.ValidString(value) {
			return false
		}
		runes += utf8.RuneCountInString(name) + utf8.RuneCountInString(value)
		if runes > prometheus.ExemplarMaxRunes {
			return false
		}
	}
	return true
}

// Observe records v on obs. If ex yields exemplar labels for ctx and obs
// implements prometheus.ExemplarObserver, the value is recorded together with
// an exemplar. Otherwise, because ex is nil, ex has nothing to attach, the
// labels are not valid exemplar labels, or obs does not support exemplars (a
// Summary, for example), v is recorded with a plain Observe.
func Observe(ctx context.Context, obs prometheus.Observer, v float64, ex Extractor) {
	if eo, ok := obs.(prometheus.ExemplarObserver); ok {
		if labels := labelsFor(ctx, ex); labels != nil {
			eo.ObserveWithExemplar(v, labels)
			return
		}
	}
	obs.Observe(v)
}

// Add adds v to c. If ex yields exemplar labels for ctx and c implements
// prometheus.ExemplarAdder, the value is added together with an exemplar.
// Otherwise it falls back to a plain Add, under the same conditions as
// Observe. Like Counter.Add, it panics if v is negative.
func Add(ctx context.Context, c prometheus.Counter, v float64, ex Extractor) {
	if ea, ok := c.(prometheus.ExemplarAdder); ok {
		if labels := labelsFor(ctx, ex); labels != nil {
			ea.AddWithExemplar(v, labels)
			return
		}
	}
	c.Add(v)
}

// Inc increments c by one, attaching an exemplar under the same conditions as
// Add. Without an exemplar it calls c.Inc, which is cheaper than Add(1).
func Inc(ctx context.Context, c prometheus.Counter, ex Extractor) {
	if ea, ok := c.(prometheus.ExemplarAdder); ok {
		if labels := labelsFor(ctx, ex); labels != nil {
			ea.AddWithExemplar(1, labels)
			return
		}
	}
	c.Inc()
}

// ObserveDuration records the time since t was created, like
// prometheus.Timer.ObserveDuration, and attaches an exemplar if ex yields valid
// labels for ctx and the Observer of the Timer supports exemplars. It returns
// the observed duration. It is meant to be deferred:
//
//	timer := prometheus.NewTimer(requestDuration)
//	defer exemplar.ObserveDuration(ctx, timer, extractor)
func ObserveDuration(ctx context.Context, t *prometheus.Timer, ex Extractor) time.Duration {
	if labels := labelsFor(ctx, ex); labels != nil {
		return t.ObserveDurationWithExemplar(labels)
	}
	return t.ObserveDuration()
}
