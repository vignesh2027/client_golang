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

// Package expect provides a declarative way to assert on the metrics exposed
// by a prometheus.Gatherer in tests.
//
// EXPERIMENTAL: The API of this package is experimental. Names and signatures
// may change in any release, and feedback is welcome.
//
// An expectation set is built with For, extended with one or more Metric
// calls, and evaluated with one of the terminal methods Check, Eventually or
// Require. Each Metric call pairs a PromQL-style instant selector with a
// Matcher. Selectors support the =, !=, =~ and !~ operators, for example:
//
//	http_requests_total{job="api", code=~"5.."}
//
// Selector regular expressions are fully anchored and a missing label is
// treated as the empty string, which is the same behavior as in PromQL.
//
// Unlike the comparison helpers in the parent testutil package, which diff
// whole exposition payloads, expectations can state that a series must be
// absent, can mix present and absent series in one assertion, and can poll
// until a condition holds. All failed expectations are reported in a single
// error, together with the closest series that share the name of the selector.
//
// The Matcher interface is public so that further conditions, for example
// ones for native histograms, can be added without changing this package.
package expect
