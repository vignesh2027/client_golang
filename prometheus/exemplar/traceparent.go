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
	"strconv"
)

const (
	// traceparentV0Len is the length of a version 00 traceparent value:
	// 2 + 1 + 32 + 1 + 16 + 1 + 2.
	traceparentV0Len = 55

	traceIDHexLen = 32
	spanIDHexLen  = 16

	// traceFlagSampled is the sampled bit of the trace flags.
	traceFlagSampled = 0x01
)

// ParseTraceparent parses a W3C Trace Context traceparent value such as
//
//	00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
//
// and returns the trace ID, the span ID (the parent ID in the specification's
// words) and whether the sampled flag is set. ok is false if the value is not
// a valid traceparent: wrong length or separators, uppercase or non-hex
// digits, the forbidden version ff, or an all-zero trace ID or span ID.
//
// Values with a version higher than 00 are accepted as long as they start with
// the version 00 fields, as the specification requires of parsers that do not
// know the version. Anything after the flags must be separated by a dash and
// is ignored.
func ParseTraceparent(s string) (traceID, spanID string, sampled, ok bool) {
	if len(s) < traceparentV0Len {
		return "", "", false, false
	}
	if s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return "", "", false, false
	}
	version := s[0:2]
	if !isLowerHex(version) || version == "ff" {
		return "", "", false, false
	}
	if len(s) > traceparentV0Len && (version == "00" || s[traceparentV0Len] != '-') {
		return "", "", false, false
	}
	traceID = s[3 : 3+traceIDHexLen]
	spanID = s[36 : 36+spanIDHexLen]
	flags := s[53:55]
	if !isLowerHex(traceID) || !isLowerHex(spanID) || !isLowerHex(flags) {
		return "", "", false, false
	}
	if isAllZero(traceID) || isAllZero(spanID) {
		return "", "", false, false
	}
	f, err := strconv.ParseUint(flags, 16, 8)
	if err != nil {
		return "", "", false, false
	}
	return traceID, spanID, f&traceFlagSampled != 0, true
}

// NewTraceparentExtractor returns an Extractor that calls get to obtain a W3C
// traceparent value for the context, usually from an incoming request header
// that a middleware stored in the context, and turns it into an exemplar the
// way NewTraceExtractor does. A missing, empty or malformed value, or a nil
// get, means no exemplar. The value is not trimmed.
//
// This is a convenience for services that propagate trace context but do not
// run a tracer in process. If a tracer is available, prefer NewTraceExtractor
// with a TraceInfo that reads the active span, because the incoming traceparent
// names the caller's span rather than the one handling the request.
func NewTraceparentExtractor(get func(ctx context.Context) string, opts ...TraceOption) Extractor {
	if get == nil {
		return NewTraceExtractor(nil, opts...)
	}
	return NewTraceExtractor(func(ctx context.Context) (string, string, bool) {
		traceID, spanID, sampled, ok := ParseTraceparent(get(ctx))
		if !ok {
			return "", "", false
		}
		return traceID, spanID, sampled
	}, opts...)
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isAllZero(s string) bool {
	for i := range len(s) {
		if s[i] != '0' {
			return false
		}
	}
	return true
}
