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
	"strings"
	"testing"
)

func TestParseSelector(t *testing.T) {
	for _, tc := range []struct {
		in      string
		want    string // Canonical form, empty if parsing must fail.
		wantErr string
	}{
		{in: `up`, want: `up`},
		{in: `  up  `, want: `up`},
		{in: `up{}`, want: `up`},
		{in: `a:b_c{job="x"}`, want: `a:b_c{job="x"}`},
		{in: `up{job="a",instance!="b"}`, want: `up{job="a",instance!="b"}`},
		{in: `up{ job = "a" , code =~ "5.." , x !~ "y|z" , }`, want: `up{job="a",code=~"5..",x!~"y|z"}`},
		{in: "up{job=`a\\b`}", want: `up{job="a\\b"}`},
		{in: `up{job="a\"b"}`, want: `up{job="a\"b"}`},
		{in: `{__name__="up"}`, want: `{__name__="up"}`},
		{in: `{__name__=~"up|down"}`, want: `{__name__=~"up|down"}`},
		{in: `{"my.metric", job="a"}`, want: `{__name__="my.metric",job="a"}`},
		{in: `up{"my.label"="a"}`, want: `up{"my.label"="a"}`},
		{in: `up{job=~".+"}`, want: `up{job=~".+"}`},
		{in: ``, wantErr: `selector is empty`},
		{in: `   `, wantErr: `selector is empty`},
		{in: `{}`, wantErr: `selector has no matchers`},
		{in: `{job=~".*"}`, wantErr: `at least one matcher that does not match the empty string`},
		{in: `{job=""}`, wantErr: `at least one matcher that does not match the empty string`},
		{in: `up{job="a"`, wantErr: `expected , or } at position 11`},
		{in: `up{job="a"} x`, wantErr: `unexpected "x" at position 13`},
		{in: `up{job}`, wantErr: `expected one of =, !=, =~ or !~ at position 7`},
		{in: `up{job=a}`, wantErr: `expected a quoted string at position 8`},
		{in: `up{job='a'}`, wantErr: `single quoted strings are not supported`},
		{in: `up{job="a}`, wantErr: `unterminated string`},
		{in: "up{job=`a}", wantErr: `unterminated raw string`},
		{in: `up{job="\q"}`, wantErr: `invalid string literal`},
		{in: `up{=="a"}`, wantErr: `expected a label name at position 4`},
		{in: `up{job=~"("}`, wantErr: `invalid regular expression "(" for label "job"`},
		{in: `1up`, wantErr: `unexpected "1" at position 1`},
	} {
		t.Run(tc.in, func(t *testing.T) {
			s, err := parseSelector(tc.in)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected an error containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := s.String(); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestSelectorMatching(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selector string
		metric   string
		labels   map[string]string
		want     bool
	}{
		{name: "equal", selector: `m{a="1"}`, metric: "m", labels: map[string]string{"a": "1"}, want: true},
		{name: "equal other value", selector: `m{a="1"}`, metric: "m", labels: map[string]string{"a": "2"}},
		{name: "other metric name", selector: `m{a="1"}`, metric: "n", labels: map[string]string{"a": "1"}},
		{name: "equal on missing label", selector: `m{a="1"}`, metric: "m"},
		{name: "not equal on missing label", selector: `m{a!="1"}`, metric: "m", want: true},
		{name: "missing label is empty string", selector: `m{a=""}`, metric: "m", want: true},
		{name: "missing label is empty for regexp", selector: `m{a!~".+"}`, metric: "m", want: true},
		{name: "regexp is anchored at the start", selector: `m{a=~"b"}`, metric: "m", labels: map[string]string{"a": "ab"}},
		{name: "regexp is anchored at the end", selector: `m{a=~"b"}`, metric: "m", labels: map[string]string{"a": "ba"}},
		{name: "regexp alternation is anchored as a whole", selector: `m{a=~"b|c"}`, metric: "m", labels: map[string]string{"a": "bc"}},
		{name: "regexp alternation", selector: `m{a=~"b|c"}`, metric: "m", labels: map[string]string{"a": "c"}, want: true},
		{name: "negated regexp", selector: `m{a!~"5.."}`, metric: "m", labels: map[string]string{"a": "500"}},
		{name: "negated regexp other value", selector: `m{a!~"5.."}`, metric: "m", labels: map[string]string{"a": "200"}, want: true},
		{name: "name regexp", selector: `{__name__=~"m|n"}`, metric: "n", want: true},
		{name: "name and name regexp", selector: `m{__name__=~"n"}`, metric: "m"},
		{name: "all matchers must hold", selector: `m{a="1",b="2"}`, metric: "m", labels: map[string]string{"a": "1", "b": "3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := parseSelector(tc.selector)
			if err != nil {
				t.Fatal(err)
			}
			if got := s.matchesName(tc.metric) && s.matchesLabels(tc.labels); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
