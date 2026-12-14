// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"container/heap"
	"fmt"
	"math/rand"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/mtime"
)

// fullScanBound visits every element, to check the pruned walk against.
func fullScanBound(h elementHeap, bound mtime.Time) mtime.Time {
	for i := range h {
		bound = mtime.Min(bound, h[i].outputBound())
	}
	return bound
}

func makeHeap(r *rand.Rand, n, residuals int, residualTS mtime.Time) elementHeap {
	h := elementHeap{}
	for i := 0; i < n; i++ {
		h = append(h, element{timestamp: mtime.Time(r.Int63n(1_000_000)), elmBytes: []byte{1}, sequence: i})
	}
	for i := 0; i < residuals; i++ {
		ts := residualTS
		if residualTS == 0 {
			ts = mtime.Time(r.Int63n(1_000_000))
		}
		h = append(h, element{timestamp: ts, elmBytes: []byte{1}, sequence: n + i,
			outputLead: r.Int63n(2_000_000)})
	}
	heap.Init(&h)
	return h
}

func TestMinOutputBoundInHeap_MatchesFullScan(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for trial := 0; trial < 2000; trial++ {
		n, res := r.Intn(50), r.Intn(10)
		var rts mtime.Time
		if r.Intn(2) == 0 {
			rts = mtime.MinTimestamp
		}
		h := makeHeap(r, n, res, rts)
		upstream := mtime.Time(r.Int63n(3_000_000))
		if r.Intn(4) == 0 {
			upstream = mtime.MaxTimestamp
		}
		if got, want := minOutputBoundInHeap(h, upstream), fullScanBound(h, upstream); got != want {
			t.Fatalf("trial %d: pruned = %v, full scan = %v (n=%d residuals=%d)", trial, got, want, n, res)
		}
	}
}

func BenchmarkOutputBound(b *testing.B) {
	for _, n := range []int{1_000, 100_000} {
		for _, res := range []int{1, 16} {
			r := rand.New(rand.NewSource(1))
			h := makeHeap(r, n, res, mtime.MinTimestamp)
			b.Run(fmt.Sprintf("pending=%d/residuals=%d/full", n, res), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					fullScanBound(h, mtime.MaxTimestamp)
				}
			})
			b.Run(fmt.Sprintf("pending=%d/residuals=%d/pruned", n, res), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					minOutputBoundInHeap(h, mtime.MaxTimestamp)
				}
			})
		}
	}
}
