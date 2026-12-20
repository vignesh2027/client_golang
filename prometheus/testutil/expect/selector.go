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
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const nameLabel = "__name__"

type matchOp string

const (
	opEqual     matchOp = "="
	opNotEqual  matchOp = "!="
	opRegexp    matchOp = "=~"
	opNotRegexp matchOp = "!~"
)

// labelMatcher is a single label condition of a selector.
type labelMatcher struct {
	name  string
	op    matchOp
	value string
	re    *regexp.Regexp // Fully anchored, set for the regexp operators only.
}

func newLabelMatcher(name string, op matchOp, value string) (*labelMatcher, error) {
	m := &labelMatcher{name: name, op: op, value: value}
	if op == opRegexp || op == opNotRegexp {
		re, err := regexp.Compile("^(?:" + value + ")$")
		if err != nil {
			return nil, fmt.Errorf("invalid regular expression %q for label %q: %w", value, name, err)
		}
		m.re = re
	}
	return m, nil
}

func (m *labelMatcher) matches(v string) bool {
	switch m.op {
	case opEqual:
		return v == m.value
	case opNotEqual:
		return v != m.value
	case opRegexp:
		return m.re.MatchString(v)
	default:
		return !m.re.MatchString(v)
	}
}

func (m *labelMatcher) String() string {
	return formatLabelName(m.name) + string(m.op) + strconv.Quote(m.value)
}

// selector is a parsed instant vector selector. It is immutable and safe for
// concurrent use.
type selector struct {
	// namePrefix is the metric name written in front of the braces, if any.
	namePrefix string
	// names holds the matchers on the metric name, labels all others.
	names, labels []*labelMatcher
}

// parseSelector parses a PromQL-style instant vector selector such as
// `name{label="value", other=~"re.*"}`. Label values must be quoted with
// double quotes or backticks. As in PromQL, at least one matcher must not
// match the empty string.
func parseSelector(in string) (*selector, error) {
	p := &selectorParser{in: in}
	s, err := p.parse()
	if err != nil {
		return nil, fmt.Errorf("invalid selector %q: %w", in, err)
	}
	return s, nil
}

type selectorParser struct {
	in  string
	pos int
}

func (p *selectorParser) errorf(format string, args ...any) error {
	return fmt.Errorf("%s at position %d", fmt.Sprintf(format, args...), p.pos+1)
}

func (p *selectorParser) skipSpace() {
	for p.pos < len(p.in) && strings.IndexByte(" \t\r\n", p.in[p.pos]) >= 0 {
		p.pos++
	}
}

func (p *selectorParser) peek() byte {
	if p.pos < len(p.in) {
		return p.in[p.pos]
	}
	return 0
}

func (p *selectorParser) ident(allowColon bool) string {
	start := p.pos
	for p.pos < len(p.in) {
		c := p.in[p.pos]
		isLetter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if isLetter || (isDigit && p.pos > start) || (allowColon && c == ':') {
			p.pos++
			continue
		}
		break
	}
	return p.in[start:p.pos]
}

func (p *selectorParser) quoted() (string, error) {
	start := p.pos
	switch q := p.peek(); q {
	case '`':
		end := strings.IndexByte(p.in[start+1:], '`')
		if end < 0 {
			return "", p.errorf("unterminated raw string")
		}
		p.pos = start + 1 + end + 1
		return p.in[start+1 : start+1+end], nil
	case '"':
		for i := start + 1; i < len(p.in); i++ {
			switch p.in[i] {
			case '\\':
				i++
			case '"':
				s, err := strconv.Unquote(p.in[start : i+1])
				if err != nil {
					return "", p.errorf("invalid string literal")
				}
				p.pos = i + 1
				return s, nil
			}
		}
		return "", p.errorf("unterminated string")
	case '\'':
		return "", p.errorf("single quoted strings are not supported, use double quotes or backticks")
	default:
		return "", p.errorf("expected a quoted string")
	}
}

func (p *selectorParser) isQuote() bool {
	c := p.peek()
	return c == '"' || c == '`' || c == '\''
}

func (p *selectorParser) operator() (matchOp, error) {
	rest := p.in[p.pos:]
	for _, op := range []matchOp{opRegexp, opNotRegexp, opNotEqual, opEqual} {
		if strings.HasPrefix(rest, string(op)) {
			p.pos += len(op)
			return op, nil
		}
	}
	return "", p.errorf("expected one of =, !=, =~ or !~")
}

func (p *selectorParser) parse() (*selector, error) {
	s := &selector{}
	p.skipSpace()
	if p.pos >= len(p.in) {
		return nil, errors.New("selector is empty")
	}
	var all []*labelMatcher
	if name := p.ident(true); name != "" {
		s.namePrefix = name
		all = append(all, &labelMatcher{name: nameLabel, op: opEqual, value: name})
	}
	p.skipSpace()
	if p.peek() == '{' {
		p.pos++
		items, err := p.matcherList()
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
	}
	p.skipSpace()
	if p.pos < len(p.in) {
		return nil, p.errorf("unexpected %q", p.in[p.pos:p.pos+1])
	}
	if len(all) == 0 {
		return nil, errors.New("selector has no matchers")
	}
	selective := false
	for _, m := range all {
		if !m.matches("") {
			selective = true
		}
		if m.name == nameLabel {
			s.names = append(s.names, m)
		} else {
			s.labels = append(s.labels, m)
		}
	}
	if !selective {
		return nil, errors.New("selector must contain at least one matcher that does not match the empty string")
	}
	return s, nil
}

// matcherList parses the part after the opening brace, including the closing
// brace.
func (p *selectorParser) matcherList() ([]*labelMatcher, error) {
	var out []*labelMatcher
	for {
		p.skipSpace()
		if p.peek() == '}' {
			p.pos++
			return out, nil
		}
		m, err := p.matcher()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
		p.skipSpace()
		switch p.peek() {
		case ',':
			p.pos++
		case '}':
		default:
			return nil, p.errorf("expected , or }")
		}
	}
}

func (p *selectorParser) matcher() (*labelMatcher, error) {
	var name string
	if p.isQuote() {
		var err error
		if name, err = p.quoted(); err != nil {
			return nil, err
		}
		p.skipSpace()
		// A lone quoted string is a UTF-8 metric name.
		if c := p.peek(); c == ',' || c == '}' {
			return &labelMatcher{name: nameLabel, op: opEqual, value: name}, nil
		}
	} else if name = p.ident(false); name == "" {
		return nil, p.errorf("expected a label name")
	}
	p.skipSpace()
	op, err := p.operator()
	if err != nil {
		return nil, err
	}
	p.skipSpace()
	value, err := p.quoted()
	if err != nil {
		return nil, err
	}
	return newLabelMatcher(name, op, value)
}

// String returns the selector in its canonical form.
func (s *selector) String() string {
	var parts []string
	for _, m := range s.names {
		if s.namePrefix != "" && m == s.names[0] {
			continue
		}
		parts = append(parts, m.String())
	}
	for _, m := range s.labels {
		parts = append(parts, m.String())
	}
	if len(parts) == 0 {
		return s.namePrefix
	}
	return s.namePrefix + "{" + strings.Join(parts, ",") + "}"
}

func (s *selector) matchesName(name string) bool {
	for _, m := range s.names {
		if !m.matches(name) {
			return false
		}
	}
	return true
}

func (s *selector) matchesLabels(labels map[string]string) bool {
	for _, m := range s.labels {
		if !m.matches(labels[m.name]) {
			return false
		}
	}
	return true
}

// score returns how many label matchers the labels satisfy.
func (s *selector) score(labels map[string]string) int {
	n := 0
	for _, m := range s.labels {
		if m.matches(labels[m.name]) {
			n++
		}
	}
	return n
}

// nearest returns up to n of the candidates that satisfy the most label
// matchers, best first. Ties are broken by the series text for a stable
// output.
func (s *selector) nearest(candidates []Series, n int) []Series {
	type scored struct {
		s     Series
		score int
		text  string
	}
	all := make([]scored, 0, len(candidates))
	for _, c := range candidates {
		all = append(all, scored{s: c, score: s.score(c.Labels), text: c.String()})
	}
	sort.SliceStable(all, func(i, j int) bool {
		if all[i].score != all[j].score {
			return all[i].score > all[j].score
		}
		return all[i].text < all[j].text
	})
	if len(all) > n {
		all = all[:n]
	}
	out := make([]Series, len(all))
	for i := range all {
		out[i] = all[i].s
	}
	return out
}

func isLegacyName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

func formatLabelName(n string) string {
	if isLegacyName(n) {
		return n
	}
	return strconv.Quote(n)
}
