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

package jobservices

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/coder"
	fnpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/fnexecution_v1"
	pipepb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/pipeline_v1"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/testing/protocmp"
)

var metSpecs = (pipepb.MonitoringInfoSpecs_Enum)(0).Descriptor().Values()

// makeInfo generates dummy Monitoring infos from a spec.
func makeInfo(enum pipepb.MonitoringInfoSpecs_Enum) *pipepb.MonitoringInfo {
	spec := proto.GetExtension(metSpecs.ByNumber(protoreflect.EnumNumber(enum)).Options(), pipepb.E_MonitoringInfoSpec).(*pipepb.MonitoringInfoSpec)

	labels := map[string]string{}
	for _, l := range spec.GetRequiredLabels() {
		labels[l] = l
	}
	return &pipepb.MonitoringInfo{
		Urn:    spec.GetUrn(),
		Type:   spec.GetType(),
		Labels: labels,
	}
}

func makeInfoWBytes(enum pipepb.MonitoringInfoSpecs_Enum, payload []byte) *pipepb.MonitoringInfo {
	info := makeInfo(enum)
	info.Payload = payload
	return info
}

// This test validates that multiple contributions are correctly summed up and accumulated.
func Test_metricsStore_ContributeMetrics(t *testing.T) {

	doubleBytes := func(v float64) []byte {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, math.Float64bits(v))
		return b
	}

	progress := func(vs ...float64) []byte {
		var buf bytes.Buffer
		coder.EncodeInt32(int32(len(vs)), &buf)
		for _, v := range vs {
			coder.EncodeDouble(v, &buf)
		}
		return buf.Bytes()
	}

	tests := []struct {
		name string

		// TODO convert input to non-legacy metrics once we support, and then delete these.
		input    []map[string][]byte
		shortIDs map[string]*pipepb.MonitoringInfo

		want []*pipepb.MonitoringInfo
	}{
		{
			name: "int64Sum",
			input: []map[string][]byte{
				{"a": []byte{3}},
				{"a": []byte{5}},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{8}),
			},
		}, {
			name: "float64Sum",
			input: []map[string][]byte{
				{"a": doubleBytes(3.14)},
				{"a": doubleBytes(1.06)},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_DOUBLE),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_DOUBLE, doubleBytes(4.20)),
			},
		}, {
			name: "progress",
			input: []map[string][]byte{
				{"a": progress(1, 2.2, 78)},
				{"a": progress(0, 7.8, 22)},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_WORK_REMAINING),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_WORK_REMAINING, progress(0, 7.8, 22)),
			},
		}, {
			name: "int64Distribution",
			input: []map[string][]byte{
				{"a": []byte{1, 2, 2, 2}},
				{"a": []byte{3, 17, 5, 7}},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_DISTRIBUTION_INT64),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_DISTRIBUTION_INT64, []byte{4, 19, 2, 7}),
			},
		}, {
			name: "int64Gauge",
			input: []map[string][]byte{
				{"a": []byte{3, 5}},
				{"a": []byte{14, 2}},
				{"a": []byte{10, 18}},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_LATEST_INT64),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_LATEST_INT64, []byte{14, 2}),
			},
		}, {
			name: "float64Gauge",
			input: []map[string][]byte{
				{"a": append([]byte{2}, doubleBytes(45)...)},
				{"a": append([]byte{17}, doubleBytes(2)...)},
				{"a": append([]byte{16}, doubleBytes(200)...)},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_LATEST_DOUBLE),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_LATEST_DOUBLE, append([]byte{17}, doubleBytes(2)...)),
			},
		}, {
			name: "stringSet",
			input: []map[string][]byte{
				{"a": []byte{0, 0, 0, 1, 1, 63}},
				{"a": []byte{0, 0, 0, 2, 1, 63, 1, 63}},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{
				"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_SET_STRING),
			},
			want: []*pipepb.MonitoringInfo{
				makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SET_STRING, []byte{0, 0, 0, 1, 1, 63}),
			},
		}, {
			name:     "boundedTrieSingleton",
			input:    []map[string][]byte{{"a": mustMarshal(t, trieSingle(0, "root", "seg"))}},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
			want:     []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, mustMarshal(t, trieSingle(100, "root", "seg")))},
		}, {
			name: "boundedTrieMergeSingletons",
			input: []map[string][]byte{
				{"a": mustMarshal(t, trieSingle(100, "root", "a"))},
				{"a": mustMarshal(t, trieSingle(100, "root", "b"))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
			want: []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, mustMarshal(t,
				trieRoot(100, trieMap{"root": trieNode(trieMap{"a": trieLeaf, "b": trieLeaf})}),
			))},
		}, {
			name: "boundedTrieMergeRoots",
			input: []map[string][]byte{
				{"a": mustMarshal(t, trieRoot(100, trieMap{"a": trieNode(trieMap{"b": trieLeaf}), "d": trieLeaf}))},
				{"a": mustMarshal(t, trieRoot(80, trieMap{"a": trieNode(trieMap{"c": trieLeaf}), "e": trieNode(trieMap{"f": trieLeaf})}))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
			want: []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, mustMarshal(t,
				trieRoot(80, trieMap{
					"a": trieNode(trieMap{"b": trieLeaf, "c": trieLeaf}),
					"d": trieLeaf,
					"e": trieNode(trieMap{"f": trieLeaf}),
				}),
			))},
		}, {
			name: "boundedTrieTruncated",
			input: []map[string][]byte{
				{"a": mustMarshal(t, trieRoot(100, trieMap{"a": trieTrunc, "b": trieNode(trieMap{"x": trieLeaf, "y": trieLeaf})}))},
				{"a": mustMarshal(t, trieRoot(100, trieMap{"a": trieNode(trieMap{"z": trieLeaf}), "b": trieTrunc, "c": trieLeaf}))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
			want: []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, mustMarshal(t,
				trieRoot(100, trieMap{"a": trieTrunc, "b": trieTrunc, "c": trieLeaf}),
			))},
		}, {
			name: "boundedTrieTrim",
			input: []map[string][]byte{
				{"a": mustMarshal(t, trieRoot(2, trieMap{"a": trieNode(trieMap{"x": trieLeaf, "y": trieLeaf})}))},
				{"a": mustMarshal(t, trieSingle(2, "b", "z"))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
			want: []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, mustMarshal(t,
				trieRoot(2, trieMap{"a": trieTrunc, "b": trieNode(trieMap{"z": trieLeaf})}),
			))},
		}, {
			name: "histogramLinear",
			input: []map[string][]byte{
				{"a": mustMarshal(t, histVal(3, linearBuckets(0, 10, 4), 1, 2))},
				{"a": mustMarshal(t, histVal(4, linearBuckets(0, 10, 4), 0, 1, 2, 1))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_USER_HISTOGRAM)},
			want:     []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_HISTOGRAM, mustMarshal(t, histVal(7, linearBuckets(0, 10, 4), 1, 3, 2, 1)))},
		}, {
			name: "histogramExponential",
			input: []map[string][]byte{
				{"a": mustMarshal(t, histVal(2, exponentialBuckets(1, 3), 1, 1, 0))},
				{"a": mustMarshal(t, histVal(5, exponentialBuckets(1, 3), 2, 0, 3))},
			},
			shortIDs: map[string]*pipepb.MonitoringInfo{"a": makeInfo(pipepb.MonitoringInfoSpecs_API_REQUEST_LATENCIES)},
			want:     []*pipepb.MonitoringInfo{makeInfoWBytes(pipepb.MonitoringInfoSpecs_API_REQUEST_LATENCIES, mustMarshal(t, histVal(7, exponentialBuckets(1, 3), 3, 1, 3)))},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ms := metricsStore{}

			ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
				MonitoringInfo: test.shortIDs,
			})

			for _, payload := range test.input {
				ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
					MonitoringData: payload,
				})
			}

			got := ms.Results(committed)

			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Fatalf("metricsStore.ContributeMetrics(%v) diff (-want,+got):\n%v", test.input, diff)
			}
		})
	}
}

func Test_metricsStore_UnresolvedCommittedPayloads(t *testing.T) {
	ms := metricsStore{}

	for i := range 2 {
		unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c1": {8}},
		})
		if diff := cmp.Diff([]string{"c1"}, unknown); diff != "" {
			t.Fatalf("call %d unknownIDs diff (-want,+got):\n%s", i, diff)
		}
	}

	ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{
			"c1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
		},
	})

	want := []*pipepb.MonitoringInfo{
		makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{16}),
	}
	if diff := cmp.Diff(want, ms.Results(committed), protocmp.Transform()); diff != "" {
		t.Fatalf("Results(committed) diff (-want,+got):\n%s", diff)
	}
}

func Test_metricsStore_UnresolvedTentativePayloads(t *testing.T) {
	ms := metricsStore{}

	for i, val := range []byte{5, 12} {
		_, unknown := ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{
			MonitoringData: map[string][]byte{"t1": {val}},
		})
		if diff := cmp.Diff([]string{"t1"}, unknown); diff != "" {
			t.Fatalf("call %d unknownIDs diff (-want,+got):\n%s", i, diff)
		}
	}

	ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{
			"t1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
		},
	})

	want := []*pipepb.MonitoringInfo{
		makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{12}),
	}
	if diff := cmp.Diff(want, ms.Results(tentative), protocmp.Transform()); diff != "" {
		t.Fatalf("Results(tentative) diff (-want,+got):\n%s", diff)
	}
}

func Test_metricsStore_DuplicateAddShortIDs(t *testing.T) {
	t.Run("sameShortID", func(t *testing.T) {
		ms := metricsStore{}
		md := &fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"c1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		}

		// Bundles 1 and 2 finish before short ID metadata arrives.
		if unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c1": {8}},
		}); len(unknown) != 1 || unknown[0] != "c1" {
			t.Fatalf("bundle 1 unknown = %v, want [c1]", unknown)
		}
		if unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c1": {8}},
		}); len(unknown) != 1 || unknown[0] != "c1" {
			t.Fatalf("bundle 2 unknown = %v, want [c1]", unknown)
		}

		// Bundle 1 registers metadata first.
		ms.AddShortIDs(md)

		// Bundle 3 contributes against the resolved short ID.
		if unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c1": {8}},
		}); len(unknown) != 0 {
			t.Fatalf("bundle 3 unknown = %v, want empty", unknown)
		}

		// Bundle 2 delivers duplicate metadata after bundle 3 updated the accumulator.
		ms.AddShortIDs(md)

		want := []*pipepb.MonitoringInfo{
			makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{24}),
		}
		if diff := cmp.Diff(want, ms.Results(committed), protocmp.Transform()); diff != "" {
			t.Fatalf("Results(committed) diff (-want,+got):\n%s", diff)
		}
	})

	t.Run("secondShortIDSameMetricKey", func(t *testing.T) {
		ms := metricsStore{}

		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c1": {8}},
		})
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"c1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		})

		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"c2": {5}},
		})
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"c2": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		})

		want := []*pipepb.MonitoringInfo{
			makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{13}),
		}
		if diff := cmp.Diff(want, ms.Results(committed), protocmp.Transform()); diff != "" {
			t.Fatalf("Results(committed) diff (-want,+got):\n%s", diff)
		}
	})
}

func Test_metricsStore_ConcurrentShortIDResolution(t *testing.T) {
	ms := metricsStore{}
	md := &fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{
			"c1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
		},
	}

	const bundles = 16
	var wg sync.WaitGroup
	wg.Add(bundles)
	for range bundles {
		go func() {
			defer wg.Done()
			ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{
				MonitoringData: map[string][]byte{"c1": {3}},
			})
			unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
				MonitoringData: map[string][]byte{"c1": {2}},
			})
			if len(unknown) > 0 {
				ms.AddShortIDs(md)
			}
			_ = ms.Results(committed)
			_ = ms.Results(tentative)
		}()
	}
	wg.Wait()

	want := []*pipepb.MonitoringInfo{
		makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{2 * bundles}),
	}
	if diff := cmp.Diff(want, ms.Results(committed), protocmp.Transform()); diff != "" {
		t.Fatalf("Results(committed) diff (-want,+got):\n%s", diff)
	}
}

func Test_metricsStore_PartialAndUnknownShortIDs(t *testing.T) {
	t.Run("partialResolutionKeepsOtherBufferedShortIDs", func(t *testing.T) {
		ms := metricsStore{}
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{
				"c1": {4},
				"c2": {7},
			},
		})

		// Resolve only c1 first; c2 must stay buffered for a later metadata response.
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"c1": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		})
		wantFirst := []*pipepb.MonitoringInfo{
			makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{4}),
		}
		if diff := cmp.Diff(wantFirst, ms.Results(committed), protocmp.Transform()); diff != "" {
			t.Fatalf("after first AddShortIDs diff (-want,+got):\n%s", diff)
		}

		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"c2": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		})
		wantBoth := []*pipepb.MonitoringInfo{
			makeInfoWBytes(pipepb.MonitoringInfoSpecs_USER_SUM_INT64, []byte{11}),
		}
		if diff := cmp.Diff(wantBoth, ms.Results(committed), protocmp.Transform()); diff != "" {
			t.Fatalf("after second AddShortIDs diff (-want,+got):\n%s", diff)
		}
	})

	t.Run("unknownUrnDropsBufferedPayloadsAndSkipsAccumulation", func(t *testing.T) {
		ms := metricsStore{}
		ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{
			MonitoringData: map[string][]byte{"u1": {1}},
		})
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"u1": {2}},
		})

		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"u1": {
					Urn:  "beam:metric:unknown_test_urn:v1",
					Type: "beam:metrics:sum_int64:v1",
				},
			},
		})
		if len(ms.unprocessedPayloads[tentative]) != 0 || len(ms.unprocessedPayloads[committed]) != 0 {
			t.Fatalf("expected unknown short ID payloads to be dropped, got %+v", ms.unprocessedPayloads)
		}

		// Also exercise accumulatePayload/contributeMetrics when shortIDsToKeys holds an unknown URN.
		ms.shortIDsToKeys = map[string]metricKey{
			"u2": ptransformKey{urn: "beam:metric:unknown_test_urn:v1", ptransform: "s1"},
		}
		if unknown := ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"u2": {3}},
		}); len(unknown) != 0 {
			t.Fatalf("unexpected unknown IDs: %v", unknown)
		}
		if got := ms.Results(committed); len(got) != 0 {
			t.Fatalf("expected no committed results, got %v", got)
		}
	})

	t.Run("malformedPayloadPanics", func(t *testing.T) {
		ms := metricsStore{}
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{
				"bad": makeInfo(pipepb.MonitoringInfoSpecs_USER_SUM_INT64),
			},
		})
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on truncated varint payload")
			}
		}()
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"bad": {0x80}},
		})
	})
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatalf("proto.Marshal(%v) failed: %v", m, err)
	}
	return b
}

func linearBuckets(start, width float64, numBuckets int32) *pipepb.HistogramValue_BucketOptions {
	return &pipepb.HistogramValue_BucketOptions{
		BucketType: &pipepb.HistogramValue_BucketOptions_Linear_{
			Linear: &pipepb.HistogramValue_BucketOptions_Linear{
				NumberOfBuckets: proto.Int32(numBuckets),
				Width:           proto.Float64(width),
				Start:           proto.Float64(start),
			},
		},
	}
}

func exponentialBuckets(scale, numBuckets int32) *pipepb.HistogramValue_BucketOptions {
	return &pipepb.HistogramValue_BucketOptions{
		BucketType: &pipepb.HistogramValue_BucketOptions_Exponential{
			Exponential: &pipepb.HistogramValue_BucketOptions_Base2Exponent{
				NumberOfBuckets: proto.Int32(numBuckets),
				Scale:           proto.Int32(scale),
			},
		},
	}
}

type trieMap = map[string]*pipepb.BoundedTrieNode

var (
	trieLeaf  = &pipepb.BoundedTrieNode{}
	trieTrunc = &pipepb.BoundedTrieNode{Truncated: true}
)

func trieNode(children trieMap) *pipepb.BoundedTrieNode {
	return &pipepb.BoundedTrieNode{Children: children}
}

func trieRoot(bound int32, children trieMap) *pipepb.BoundedTrie {
	return &pipepb.BoundedTrie{Bound: bound, Root: trieNode(children)}
}

func trieSingle(bound int32, segs ...string) *pipepb.BoundedTrie {
	return &pipepb.BoundedTrie{Bound: bound, Singleton: segs}
}

func histVal(count int64, opts *pipepb.HistogramValue_BucketOptions, counts ...int64) *pipepb.HistogramValue {
	return &pipepb.HistogramValue{Count: proto.Int64(count), BucketOptions: opts, BucketCounts: counts}
}

func assertSingleMetric(t *testing.T, ms *metricsStore, dur durability, want proto.Message) {
	t.Helper()
	got := ms.Results(dur)
	if len(got) != 1 {
		t.Fatalf("Results(%v) len = %d, want 1", dur, len(got))
	}
	actual := want.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(got[0].GetPayload(), actual); err != nil {
		t.Fatalf("proto.Unmarshal failed: %v", err)
	}
	if diff := cmp.Diff(want, actual, protocmp.Transform()); diff != "" {
		t.Fatalf("metric payload diff (-want,+got):\n%v", diff)
	}
}

func assertAccumulated(t *testing.T, spec pipepb.MonitoringInfoSpecs_Enum, want proto.Message, msgs ...proto.Message) {
	t.Helper()
	ms := metricsStore{}
	ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{"m": makeInfo(spec)},
	})
	for _, msg := range msgs {
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{
			MonitoringData: map[string][]byte{"m": mustMarshal(t, msg)},
		})
	}
	assertSingleMetric(t, &ms, committed, want)
}

func Test_metricsStore_BoundedTrieTentativeVsCommitted(t *testing.T) {
	ms := metricsStore{}
	ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{"t": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
	})
	first := mustMarshal(t, trieSingle(100, "ns", "one"))
	second := mustMarshal(t, trieSingle(50, "ns", "two"))

	for _, p := range [][]byte{first, second, mustMarshal(t, &pipepb.BoundedTrie{Bound: 10})} {
		ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{MonitoringData: map[string][]byte{"t": p}})
	}
	assertSingleMetric(t, &ms, tentative, trieSingle(50, "ns", "two"))

	for _, p := range [][]byte{first, first, second, mustMarshal(t, &pipepb.BoundedTrie{Bound: 10})} {
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{MonitoringData: map[string][]byte{"t": p}})
	}
	assertSingleMetric(t, &ms, committed, trieRoot(50, trieMap{"ns": trieNode(trieMap{"one": trieLeaf, "two": trieLeaf})}))
}

func Test_metricsStore_HistogramTentativeVsCommitted(t *testing.T) {
	ms := metricsStore{}
	ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
		MonitoringInfo: map[string]*pipepb.MonitoringInfo{"h": makeInfo(pipepb.MonitoringInfoSpecs_USER_HISTOGRAM)},
	})
	opts := linearBuckets(0, 10, 4)
	first := mustMarshal(t, histVal(2, opts, 1, 1, 0, 0))
	second := mustMarshal(t, histVal(5, opts, 0, 2, 3, 0))
	mismatched := mustMarshal(t, histVal(9, linearBuckets(0, 20, 4), 9, 0, 0, 0))

	for _, p := range [][]byte{first, second, mustMarshal(t, &pipepb.HistogramValue{}), mustMarshal(t, histVal(9, nil, 9))} {
		ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{MonitoringData: map[string][]byte{"h": p}})
	}
	assertSingleMetric(t, &ms, tentative, histVal(5, opts, 0, 2, 3, 0))

	for _, p := range [][]byte{first, second, mismatched} {
		ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{MonitoringData: map[string][]byte{"h": p}})
	}
	assertSingleMetric(t, &ms, committed, histVal(7, opts, 1, 3, 3, 0))
}

func Test_metricsStore_BoundedTrieEdgeCases(t *testing.T) {
	abTrie := trieRoot(100, trieMap{"a": trieNode(trieMap{"b": trieLeaf})})
	type trieCase struct {
		name  string
		tries []proto.Message
		want  *pipepb.BoundedTrie
		runs  int
	}
	tests := []trieCase{
		{
			name:  "oversizedSingleRootTrimmed",
			tries: []proto.Message{trieRoot(2, trieMap{"a": trieNode(trieMap{"x": trieLeaf, "y": trieLeaf}), "b": trieNode(trieMap{"z": trieLeaf})})},
			want:  trieRoot(2, trieMap{"a": trieTrunc, "b": trieNode(trieMap{"z": trieLeaf})}),
		},
		{
			name:  "trimDeterministicTieBreaking",
			runs:  20,
			tries: []proto.Message{trieRoot(3, trieMap{"a": trieNode(trieMap{"x": trieLeaf, "y": trieLeaf}), "b": trieNode(trieMap{"u": trieLeaf, "v": trieLeaf})})},
			want:  trieRoot(3, trieMap{"a": trieTrunc, "b": trieNode(trieMap{"u": trieLeaf, "v": trieLeaf})}),
		},
		{
			name:  "boundOneCollapsesToTruncatedRoot",
			tries: []proto.Message{trieSingle(1, "a"), trieSingle(1, "b")},
			want:  &pipepb.BoundedTrie{Bound: 1, Root: trieTrunc},
		},
		{
			name:  "emptyBeforeNonEmptyUsesNonEmptyBound",
			tries: []proto.Message{&pipepb.BoundedTrie{Bound: 5}, trieSingle(20, "a")},
			want:  trieSingle(20, "a"),
		},
		{
			name: "boundLoweringTrimWithoutNewPaths",
			tries: []proto.Message{
				trieRoot(100, trieMap{"a": trieNode(trieMap{"x": trieLeaf, "y": trieLeaf}), "b": trieNode(trieMap{"z": trieLeaf})}),
				trieSingle(2, "b", "z"),
			},
			want: trieRoot(2, trieMap{"a": trieTrunc, "b": trieNode(trieMap{"z": trieLeaf})}),
		},
	}

	// Symmetric order cases: prefix/extension merges (singleton and root).
	symCases := []struct {
		name string
		a, b proto.Message
		want *pipepb.BoundedTrie
	}{
		{"prefixExtensionSingleton", trieSingle(100, "a"), trieSingle(100, "a", "b"), abTrie},
		{"prefixExtensionRoot", trieRoot(100, trieMap{"a": trieLeaf}), abTrie, abTrie},
	}
	for _, s := range symCases {
		tests = append(tests,
			trieCase{s.name + "AB", []proto.Message{s.a, s.b}, s.want, 1},
			trieCase{s.name + "BA", []proto.Message{s.b, s.a}, s.want, 1},
		)
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for range max(1, tc.runs) {
				assertAccumulated(t, pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE, tc.want, tc.tries...)
			}
		})
	}

	t.Run("onlyEmptyEmitsNothing", func(t *testing.T) {
		ms := metricsStore{}
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{"t": makeInfo(pipepb.MonitoringInfoSpecs_USER_BOUNDED_TRIE)},
		})
		for _, bound := range []int32{10, 5} {
			b := mustMarshal(t, &pipepb.BoundedTrie{Bound: bound})
			ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{MonitoringData: map[string][]byte{"t": b}})
			ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{MonitoringData: map[string][]byte{"t": b}})
		}
		if got := ms.Results(tentative); len(got) != 0 {
			t.Fatalf("Results(tentative) = %v, want empty", got)
		}
		if got := ms.Results(committed); len(got) != 0 {
			t.Fatalf("Results(committed) = %v, want empty", got)
		}
		if got := (&boundedTrie{}).toProto(userMetricKey{}); got != nil {
			t.Fatalf("empty boundedTrie.toProto() = %v, want nil", got)
		}
	})
}

func Test_metricsStore_HistogramEdgeCases(t *testing.T) {
	linZero := linearBuckets(0, 10, 4)
	linUnset := &pipepb.HistogramValue_BucketOptions{
		BucketType: &pipepb.HistogramValue_BucketOptions_Linear_{
			Linear: &pipepb.HistogramValue_BucketOptions_Linear{NumberOfBuckets: proto.Int32(4), Width: proto.Float64(10)},
		},
	}
	expZero := exponentialBuckets(0, 3)
	expUnset := &pipepb.HistogramValue_BucketOptions{
		BucketType: &pipepb.HistogramValue_BucketOptions_Exponential{
			Exponential: &pipepb.HistogramValue_BucketOptions_Base2Exponent{NumberOfBuckets: proto.Int32(3)},
		},
	}
	validLin := histVal(2, linZero, 1, 1)
	validExp := histVal(5, exponentialBuckets(1, 4), 2, 3)

	tests := []struct {
		name    string
		updates []proto.Message
		want    *pipepb.HistogramValue
	}{
		{
			name: "ignoresEmptyNilInvalidAndOverlongUpdates",
			updates: []proto.Message{
				&pipepb.HistogramValue{},
				&pipepb.HistogramValue{BucketOptions: &pipepb.HistogramValue_BucketOptions{}},
				histVal(5, nil, 1, 1, 1, 1, 1),
				histVal(3, &pipepb.HistogramValue_BucketOptions{}, 1, 2),
				histVal(1, linearBuckets(0, 10, 0), 1),
				histVal(1, linearBuckets(0, 0, 4), 1),
				histVal(1, linearBuckets(0, math.NaN(), 4), 1),
				histVal(1, linearBuckets(math.Inf(1), 10, 4), 1),
				histVal(1, exponentialBuckets(1, 0), 1),
				histVal(1, exponentialBuckets(-4, 3), 1),
				histVal(1, exponentialBuckets(4, 3), 1),
				histVal(-1, linZero, 0),
				histVal(1, linZero, 2, -1),
				histVal(5, linZero, 1, 1, 1, 1, 1),
				validLin,
				&pipepb.HistogramValue{},
				histVal(7, nil, 1, 1, 1, 1, 3),
				histVal(6, linZero, 1, 1, 1, 1, 2),
				histVal(-1, linZero, 1),
				histVal(1, linZero, 0, -1),
			},
			want: validLin,
		},
		{name: "expMinScaleAccepted", updates: []proto.Message{histVal(2, exponentialBuckets(-3, 3), 1, 1)}, want: histVal(2, exponentialBuckets(-3, 3), 1, 1)},
		{name: "expMaxScaleAccepted", updates: []proto.Message{histVal(2, exponentialBuckets(3, 3), 1, 1)}, want: histVal(2, exponentialBuckets(3, 3), 1, 1)},
		{name: "countExceedsSumOfBucketCounts", updates: []proto.Message{histVal(5, linZero, 1, 2), histVal(4, linZero, 0, 1)}, want: histVal(9, linZero, 1, 3)},
		{name: "linearThenExponentialMismatch", updates: []proto.Message{validLin, validExp}, want: validLin},
		{name: "exponentialThenLinearMismatch", updates: []proto.Message{validExp, validLin}, want: validExp},
		{name: "linearExplicitZeroThenUnsetStart", updates: []proto.Message{histVal(2, linZero, 1, 1), histVal(3, linUnset, 0, 1, 2)}, want: histVal(5, linZero, 1, 2, 2)},
		{name: "linearUnsetThenExplicitZeroStart", updates: []proto.Message{histVal(3, linUnset, 0, 1, 2), histVal(2, linZero, 1, 1)}, want: histVal(5, linUnset, 1, 2, 2)},
		{name: "expExplicitZeroThenUnsetScale", updates: []proto.Message{histVal(2, expZero, 1, 1), histVal(3, expUnset, 0, 1, 2)}, want: histVal(5, expZero, 1, 2, 2)},
		{name: "expUnsetThenExplicitZeroScale", updates: []proto.Message{histVal(3, expUnset, 0, 1, 2), histVal(2, expZero, 1, 1)}, want: histVal(5, expUnset, 1, 2, 2)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertAccumulated(t, pipepb.MonitoringInfoSpecs_USER_HISTOGRAM, tc.want, tc.updates...)
		})
	}

	t.Run("onlyEmptyOrInvalidEmitsNothing", func(t *testing.T) {
		ms := metricsStore{}
		ms.AddShortIDs(&fnpb.MonitoringInfosMetadataResponse{
			MonitoringInfo: map[string]*pipepb.MonitoringInfo{"h": makeInfo(pipepb.MonitoringInfoSpecs_USER_HISTOGRAM)},
		})
		for _, msg := range []proto.Message{
			&pipepb.HistogramValue{},
			&pipepb.HistogramValue{BucketOptions: &pipepb.HistogramValue_BucketOptions{}},
			histVal(5, nil, 1),
			histVal(1, exponentialBuckets(4, 3), 1),
			histVal(-1, linZero, 1),
		} {
			b := mustMarshal(t, msg)
			ms.ContributeTentativeMetrics(&fnpb.ProcessBundleProgressResponse{MonitoringData: map[string][]byte{"h": b}})
			ms.ContributeFinalMetrics(&fnpb.ProcessBundleResponse{MonitoringData: map[string][]byte{"h": b}})
		}
		if got := ms.Results(tentative); len(got) != 0 {
			t.Fatalf("Results(tentative) = %v, want empty", got)
		}
		if got := ms.Results(committed); len(got) != 0 {
			t.Fatalf("Results(committed) = %v, want empty", got)
		}
		if got := (&histogramInt64{}).toProto(userMetricKey{}); got != nil {
			t.Fatalf("uninitialized histogramInt64.toProto() = %v, want nil", got)
		}
	})
}
