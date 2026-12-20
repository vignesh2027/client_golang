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
	"reflect"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func equal(t *testing.T, want, got any, msg ...any) {
	t.Helper()
	if d := cmp.Diff(want, got); d != "" {
		t.Fatalf("unexpected value %v (-want +got):\n%s", msg, d)
	}
}

func isTrue(t *testing.T, v bool, msg ...any) {
	t.Helper()
	if !v {
		t.Fatalf("expected true %v", msg)
	}
}

func isFalse(t *testing.T, v bool, msg ...any) {
	t.Helper()
	if v {
		t.Fatalf("expected false %v", msg)
	}
}

func hasLen(t *testing.T, v any, n int) {
	t.Helper()
	if l := reflect.ValueOf(v).Len(); l != n {
		t.Fatalf("expected length %d, got %d (%v)", n, l, v)
	}
}

func isEmpty(t *testing.T, v any) {
	t.Helper()
	if l := reflect.ValueOf(v).Len(); l != 0 {
		t.Fatalf("expected empty, got %v", v)
	}
}

func contains[K comparable, V any](t *testing.T, m map[K]V, k K) {
	t.Helper()
	if _, ok := m[k]; !ok {
		t.Fatalf("expected key %v in %v", k, m)
	}
}
