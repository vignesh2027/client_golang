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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/exemplar"
)

func infoOf(traceID, spanID string, sampled bool) exemplar.TraceInfo {
	return func(context.Context) (string, string, bool) { return traceID, spanID, sampled }
}

func TestNewTraceExtractor(t *testing.T) {
	const tid, sid = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"

	for _, tc := range []struct {
		name   string
		info   exemplar.TraceInfo
		opts   []exemplar.TraceOption
		want   prometheus.Labels
		wantOK bool
	}{
		{
			name:   "sampled with defaults",
			info:   infoOf(tid, sid, true),
			want:   prometheus.Labels{"trace_id": tid, "span_id": sid},
			wantOK: true,
		},
		{
			name: "unsampled is skipped by default",
			info: infoOf(tid, sid, false),
		},
		{
			name:   "unsampled kept with WithSampledOnly(false)",
			info:   infoOf(tid, sid, false),
			opts:   []exemplar.TraceOption{exemplar.WithSampledOnly(false)},
			want:   prometheus.Labels{"trace_id": tid, "span_id": sid},
			wantOK: true,
		},
		{
			name: "no active trace",
			info: infoOf("", sid, true),
		},
		{
			name:   "no span ID",
			info:   infoOf(tid, "", true),
			want:   prometheus.Labels{"trace_id": tid},
			wantOK: true,
		},
		{
			name: "custom label names",
			info: infoOf(tid, sid, true),
			opts: []exemplar.TraceOption{
				exemplar.WithTraceIDLabel("traceID"),
				exemplar.WithSpanIDLabel("spanID"),
			},
			want:   prometheus.Labels{"traceID": tid, "spanID": sid},
			wantOK: true,
		},
		{
			name:   "empty span label name drops the span ID",
			info:   infoOf(tid, sid, true),
			opts:   []exemplar.TraceOption{exemplar.WithSpanIDLabel("")},
			want:   prometheus.Labels{"trace_id": tid},
			wantOK: true,
		},
		{
			name:   "span label equal to trace label drops the span ID",
			info:   infoOf(tid, sid, true),
			opts:   []exemplar.TraceOption{exemplar.WithSpanIDLabel("trace_id")},
			want:   prometheus.Labels{"trace_id": tid},
			wantOK: true,
		},
		{
			name:   "empty trace label name keeps the default",
			info:   infoOf(tid, sid, true),
			opts:   []exemplar.TraceOption{exemplar.WithTraceIDLabel("")},
			want:   prometheus.Labels{"trace_id": tid, "span_id": sid},
			wantOK: true,
		},
		{
			name:   "nil option is ignored",
			info:   infoOf(tid, sid, true),
			opts:   []exemplar.TraceOption{nil},
			want:   prometheus.Labels{"trace_id": tid, "span_id": sid},
			wantOK: true,
		},
		{
			name: "nil info",
			info: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := exemplar.NewTraceExtractor(tc.info, tc.opts...)(context.Background())
			equal(t, tc.wantOK, ok)
			equal(t, tc.want, got)
		})
	}
}

func TestNewTraceExtractorPassesContext(t *testing.T) {
	type key struct{}
	ex := exemplar.NewTraceExtractor(func(ctx context.Context) (string, string, bool) {
		id, _ := ctx.Value(key{}).(string)
		return id, "", true
	})

	got, ok := ex(context.WithValue(context.Background(), key{}, "abc"))
	isTrue(t, ok)
	equal(t, prometheus.Labels{"trace_id": "abc"}, got)

	_, ok = ex(context.Background())
	isFalse(t, ok)
}

func TestNewTraceExtractorReturnsFreshMaps(t *testing.T) {
	ex := exemplar.NewTraceExtractor(infoOf("a", "b", true))
	first, _ := ex(context.Background())
	first["trace_id"] = "changed"
	second, _ := ex(context.Background())
	equal(t, "a", second["trace_id"])
}
