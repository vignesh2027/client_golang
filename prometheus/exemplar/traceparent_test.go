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
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/exemplar"
)

func TestParseTraceparent(t *testing.T) {
	const (
		tid = "4bf92f3577b34da6a3ce929d0e0e4736"
		sid = "00f067aa0ba902b7"
	)
	for _, tc := range []struct {
		name        string
		in          string
		wantSampled bool
		wantOK      bool
	}{
		{name: "sampled", in: "00-" + tid + "-" + sid + "-01", wantSampled: true, wantOK: true},
		{name: "not sampled", in: "00-" + tid + "-" + sid + "-00", wantOK: true},
		{name: "other flag bits do not matter", in: "00-" + tid + "-" + sid + "-02", wantOK: true},
		{name: "sampled bit with other bits", in: "00-" + tid + "-" + sid + "-03", wantSampled: true, wantOK: true},
		{name: "future version with extra fields", in: "01-" + tid + "-" + sid + "-01-extra", wantSampled: true, wantOK: true},
		{name: "future version exact length", in: "cc-" + tid + "-" + sid + "-01", wantSampled: true, wantOK: true},
		{name: "version 00 with extra fields", in: "00-" + tid + "-" + sid + "-01-extra"},
		{name: "future version without separator", in: "01-" + tid + "-" + sid + "-01extra"},
		{name: "version ff", in: "ff-" + tid + "-" + sid + "-01"},
		{name: "empty", in: ""},
		{name: "too short", in: "00-" + tid + "-" + sid + "-0"},
		{name: "uppercase trace ID", in: "00-4BF92F3577B34DA6A3CE929D0E0E4736-" + sid + "-01"},
		{name: "non hex trace ID", in: "00-4bf92f3577b34da6a3ce929d0e0e473g-" + sid + "-01"},
		{name: "non hex span ID", in: "00-" + tid + "-00f067aa0ba902bz-01"},
		{name: "non hex flags", in: "00-" + tid + "-" + sid + "-0g"},
		{name: "non hex version", in: "0g-" + tid + "-" + sid + "-01"},
		{name: "zero trace ID", in: "00-00000000000000000000000000000000-" + sid + "-01"},
		{name: "zero span ID", in: "00-" + tid + "-0000000000000000-01"},
		{name: "wrong separator", in: "00_" + tid + "-" + sid + "-01"},
		{name: "wrong second separator", in: "00-" + tid + "_" + sid + "-01"},
		{name: "wrong third separator", in: "00-" + tid + "-" + sid + "_01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			traceID, spanID, sampled, ok := exemplar.ParseTraceparent(tc.in)
			equal(t, tc.wantOK, ok)
			equal(t, tc.wantSampled, sampled)
			if tc.wantOK {
				equal(t, tid, traceID)
				equal(t, sid, spanID)
			} else {
				isEmpty(t, traceID)
				isEmpty(t, spanID)
			}
		})
	}
}

func TestNewTraceparentExtractor(t *testing.T) {
	type key struct{}
	get := func(ctx context.Context) string {
		s, _ := ctx.Value(key{}).(string)
		return s
	}
	const (
		sampled   = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		unsampled = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
	)

	ex := exemplar.NewTraceparentExtractor(get)

	got, ok := ex(context.WithValue(context.Background(), key{}, sampled))
	isTrue(t, ok)
	equal(t, map[string]string{
		"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
		"span_id":  "00f067aa0ba902b7",
	}, map[string]string(got))

	_, ok = ex(context.WithValue(context.Background(), key{}, " "+sampled))
	isFalse(t, ok, "surrounding whitespace is not accepted")

	_, ok = ex(context.WithValue(context.Background(), key{}, unsampled))
	isFalse(t, ok, "unsampled is skipped by default")

	_, ok = ex(context.WithValue(context.Background(), key{}, "garbage"))
	isFalse(t, ok)

	_, ok = ex(context.Background())
	isFalse(t, ok, "missing header")

	got, ok = exemplar.NewTraceparentExtractor(get, exemplar.WithSampledOnly(false), exemplar.WithTraceIDLabel("traceID"))(
		context.WithValue(context.Background(), key{}, unsampled))
	isTrue(t, ok)
	contains(t, map[string]string(got), "traceID")

	_, ok = exemplar.NewTraceparentExtractor(nil)(context.Background())
	isFalse(t, ok, "nil getter")
}

func FuzzParseTraceparent(f *testing.F) {
	f.Add("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	f.Add("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-x")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		traceID, spanID, _, ok := exemplar.ParseTraceparent(s)
		if !ok {
			isEmpty(t, traceID)
			isEmpty(t, spanID)
			return
		}
		hasLen(t, traceID, 32)
		hasLen(t, spanID, 16)
	})
}
