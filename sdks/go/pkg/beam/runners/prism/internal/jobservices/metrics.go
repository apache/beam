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
	"fmt"
	"hash/maphash"
	"log/slog"
	"math"
	"slices"
	"sort"
	"sync"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/coder"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/metrics"
	fnpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/fnexecution_v1"
	pipepb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/pipeline_v1"
	"golang.org/x/exp/constraints"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type labelsToKeyFunc func(string, map[string]string) metricKey

type urnOps struct {
	// keyFn produces the key for this metric from the labels.
	// based on the required label set for the metric from it's spec.
	keyFn labelsToKeyFunc
	// newAccum produces an accumulator assuming we don't have an accumulator for it already.
	// based on the type urn of the metric from it's spec.
	newAccum accumFactory
}

var (
	mUrn2Ops = map[string]urnOps{}
)

func init() {
	mUrn2Spec := map[string]*pipepb.MonitoringInfoSpec{}
	specs := (pipepb.MonitoringInfoSpecs_Enum)(0).Descriptor().Values()
	for i := 0; i < specs.Len(); i++ {
		enum := specs.ByNumber(protoreflect.EnumNumber(i))
		spec := proto.GetExtension(enum.Options(), pipepb.E_MonitoringInfoSpec).(*pipepb.MonitoringInfoSpec)
		mUrn2Spec[spec.GetUrn()] = spec
	}
	mUrn2Ops = buildUrnToOpsMap(mUrn2Spec)
}

// Should probably just construct a slice or map to get the urns out
// since we'll ultimately be using them a lot.
var metTyps = (pipepb.MonitoringInfoTypeUrns_Enum)(0).Descriptor().Values()

func getMetTyp(t pipepb.MonitoringInfoTypeUrns_Enum) string {
	return proto.GetExtension(metTyps.ByNumber(protoreflect.EnumNumber(t)).Options(), pipepb.E_BeamUrn).(string)
}

func buildUrnToOpsMap(mUrn2Spec map[string]*pipepb.MonitoringInfoSpec) map[string]urnOps {
	var hasher maphash.Hash

	props := (pipepb.MonitoringInfo_MonitoringInfoLabels)(0).Descriptor().Values()
	getProp := func(l pipepb.MonitoringInfo_MonitoringInfoLabels) string {
		return proto.GetExtension(props.ByNumber(protoreflect.EnumNumber(l)).Options(), pipepb.E_LabelProps).(*pipepb.MonitoringInfoLabelProps).GetName()
	}

	l2func := make(map[uint64]labelsToKeyFunc)
	labelsToKey := func(required []pipepb.MonitoringInfo_MonitoringInfoLabels, fn labelsToKeyFunc) {
		hasher.Reset()
		// We need the string versions of things to sort against
		// for consistent hashing.
		var req []string
		for _, l := range required {
			v := getProp(l)
			req = append(req, v)
		}
		sort.Strings(req)
		for _, v := range req {
			hasher.WriteString(v)
		}
		key := hasher.Sum64()
		l2func[key] = fn
	}
	ls := func(ls ...pipepb.MonitoringInfo_MonitoringInfoLabels) []pipepb.MonitoringInfo_MonitoringInfoLabels {
		return ls
	}

	ptransformLabel := getProp(pipepb.MonitoringInfo_TRANSFORM)
	namespaceLabel := getProp(pipepb.MonitoringInfo_NAMESPACE)
	nameLabel := getProp(pipepb.MonitoringInfo_NAME)
	pcollectionLabel := getProp(pipepb.MonitoringInfo_PCOLLECTION)
	statusLabel := getProp(pipepb.MonitoringInfo_STATUS)
	serviceLabel := getProp(pipepb.MonitoringInfo_SERVICE)
	resourceLabel := getProp(pipepb.MonitoringInfo_RESOURCE)
	methodLabel := getProp(pipepb.MonitoringInfo_METHOD)

	// Here's where we build the raw map from kinds of labels to the actual functions.
	labelsToKey(ls(pipepb.MonitoringInfo_TRANSFORM,
		pipepb.MonitoringInfo_NAMESPACE,
		pipepb.MonitoringInfo_NAME),
		func(urn string, labels map[string]string) metricKey {
			return userMetricKey{
				urn:        urn,
				ptransform: labels[ptransformLabel],
				namespace:  labels[namespaceLabel],
				name:       labels[nameLabel],
			}
		})
	labelsToKey(ls(pipepb.MonitoringInfo_TRANSFORM),
		func(urn string, labels map[string]string) metricKey {
			return ptransformKey{
				urn:        urn,
				ptransform: labels[ptransformLabel],
			}
		})
	labelsToKey(ls(pipepb.MonitoringInfo_PCOLLECTION),
		func(urn string, labels map[string]string) metricKey {
			return pcollectionKey{
				urn:         urn,
				pcollection: labels[pcollectionLabel],
			}
		})
	labelsToKey(ls(pipepb.MonitoringInfo_SERVICE,
		pipepb.MonitoringInfo_METHOD,
		pipepb.MonitoringInfo_RESOURCE,
		pipepb.MonitoringInfo_TRANSFORM,
		pipepb.MonitoringInfo_STATUS),
		func(urn string, labels map[string]string) metricKey {
			return apiRequestKey{
				urn:        urn,
				service:    labels[serviceLabel],
				method:     labels[methodLabel],
				resource:   labels[resourceLabel],
				ptransform: labels[ptransformLabel],
				status:     labels[statusLabel],
			}
		})
	labelsToKey(ls(pipepb.MonitoringInfo_SERVICE,
		pipepb.MonitoringInfo_METHOD,
		pipepb.MonitoringInfo_RESOURCE,
		pipepb.MonitoringInfo_TRANSFORM),
		func(urn string, labels map[string]string) metricKey {
			return apiRequestLatenciesKey{
				urn:        urn,
				service:    labels[serviceLabel],
				method:     labels[methodLabel],
				resource:   labels[resourceLabel],
				ptransform: labels[ptransformLabel],
			}
		})

	// Specify accumulator decoders for all the metric types.
	// These are a combination of the decoder (accepting the payload bytes)
	// and represent how we hold onto them. Ultimately, these will also be
	// able to extract back out to the protos.

	typ2accumFac := map[string]accumFactory{
		getMetTyp(pipepb.MonitoringInfoTypeUrns_SUM_INT64_TYPE):  func() metricAccumulator { return &sumInt64{} },
		getMetTyp(pipepb.MonitoringInfoTypeUrns_SUM_DOUBLE_TYPE): func() metricAccumulator { return &sumFloat64{} },
		getMetTyp(pipepb.MonitoringInfoTypeUrns_DISTRIBUTION_INT64_TYPE): func() metricAccumulator {
			// Defaults should be safe since the metric only exists if we get any values at all.
			return &distributionInt64{dist: metrics.DistributionValue{Min: math.MaxInt64, Max: math.MinInt64}}
		},
		getMetTyp(pipepb.MonitoringInfoTypeUrns_LATEST_INT64_TYPE): func() metricAccumulator {
			// Initializes the gauge so any new value will override it.
			return &gaugeInt64{millisSinceEpoch: math.MinInt64}
		},
		getMetTyp(pipepb.MonitoringInfoTypeUrns_LATEST_DOUBLE_TYPE): func() metricAccumulator {
			// Initializes the gauge so any new value will override it.
			return &gaugeFloat64{millisSinceEpoch: math.MinInt64}
		},
		getMetTyp(pipepb.MonitoringInfoTypeUrns_SET_STRING_TYPE): func() metricAccumulator {
			return &stringSet{set: map[string]struct{}{}}
		},
		getMetTyp(pipepb.MonitoringInfoTypeUrns_BOUNDED_TRIE_TYPE): func() metricAccumulator { return &boundedTrie{} },
		getMetTyp(pipepb.MonitoringInfoTypeUrns_HISTOGRAM):         func() metricAccumulator { return &histogramInt64{} },
		getMetTyp(pipepb.MonitoringInfoTypeUrns_PROGRESS_TYPE):     func() metricAccumulator { return &progress{} },
	}

	ret := make(map[string]urnOps)
	for urn, spec := range mUrn2Spec {
		hasher.Reset()
		sorted := spec.GetRequiredLabels()
		sort.Strings(sorted)
		for _, l := range sorted {
			hasher.WriteString(l)
		}
		key := hasher.Sum64()
		fn, ok := l2func[key]
		if !ok {
			slog.Debug("unknown MonitoringSpec required Labels",
				slog.String("urn", spec.GetType()),
				slog.String("key", spec.GetType()),
				slog.Any("sortedlabels", sorted))
			continue
		}
		fac, ok := typ2accumFac[spec.GetType()]
		if !ok {
			slog.Debug("unknown MonitoringSpec type")
			continue
		}
		ret[urn] = urnOps{
			keyFn:    fn,
			newAccum: fac,
		}
	}
	return ret
}

type sumInt64 struct {
	sum int64
}

func (m *sumInt64) accumulate(pyld []byte) error {
	v, err := coder.DecodeVarInt(bytes.NewBuffer(pyld))
	if err != nil {
		return err
	}
	m.sum += v
	return nil
}

func (m *sumInt64) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeVarInt(m.sum, &buf)
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_SUM_INT64_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

type sumFloat64 struct {
	sum float64
}

func (m *sumFloat64) accumulate(pyld []byte) error {
	v, err := coder.DecodeDouble(bytes.NewBuffer(pyld))
	if err != nil {
		return err
	}
	m.sum += v
	return nil
}

func (m *sumFloat64) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeDouble(m.sum, &buf)
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_SUM_DOUBLE_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

type progress struct {
	snap []float64
}

func (m *progress) accumulate(pyld []byte) error {
	buf := bytes.NewBuffer(pyld)
	// Assuming known length iterable
	n, err := coder.DecodeInt32(buf)
	if err != nil {
		return err
	}
	progs := make([]float64, 0, n)
	for i := int32(0); i < n; i++ {
		v, err := coder.DecodeDouble(buf)
		if err != nil {
			return err
		}
		progs = append(progs, v)
	}
	m.snap = progs
	return nil
}

func (m *progress) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeInt32(int32(len(m.snap)), &buf)
	for _, v := range m.snap {
		coder.EncodeDouble(v, &buf)
	}
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_PROGRESS_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

func ordMin[T constraints.Ordered](a T, b T) T {
	if a < b {
		return a
	}
	return b
}

func ordMax[T constraints.Ordered](a T, b T) T {
	if a > b {
		return a
	}
	return b
}

type distributionInt64 struct {
	dist metrics.DistributionValue
}

func (m *distributionInt64) accumulate(pyld []byte) error {
	buf := bytes.NewBuffer(pyld)
	var dist metrics.DistributionValue
	var err error
	if dist.Count, err = coder.DecodeVarInt(buf); err != nil {
		return err
	}
	if dist.Count == 0 {
		// When there is no elements reported, the payload may contain the values
		// for count, sum, min and max, or it may contain only one 0x00 byte for
		// count. No matter what, we will skip aggregation in this case.
		return nil
	}
	if dist.Sum, err = coder.DecodeVarInt(buf); err != nil {
		return err
	}
	if dist.Min, err = coder.DecodeVarInt(buf); err != nil {
		return err
	}
	if dist.Max, err = coder.DecodeVarInt(buf); err != nil {
		return err
	}
	m.dist = metrics.DistributionValue{
		Count: m.dist.Count + dist.Count,
		Sum:   m.dist.Sum + dist.Sum,
		Min:   ordMin(m.dist.Min, dist.Min),
		Max:   ordMax(m.dist.Max, dist.Max),
	}
	return nil
}

func (m *distributionInt64) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeVarInt(m.dist.Count, &buf)
	coder.EncodeVarInt(m.dist.Sum, &buf)
	coder.EncodeVarInt(m.dist.Min, &buf)
	coder.EncodeVarInt(m.dist.Max, &buf)
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_DISTRIBUTION_INT64_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

type gaugeInt64 struct {
	millisSinceEpoch int64
	val              int64
}

func (m *gaugeInt64) accumulate(pyld []byte) error {
	buf := bytes.NewBuffer(pyld)

	timestamp, err := coder.DecodeVarInt(buf)
	if err != nil {
		return err
	}
	if m.millisSinceEpoch > timestamp {
		// Drop values that are older than what we have already.
		return nil
	}
	val, err := coder.DecodeVarInt(buf)
	if err != nil {
		return err
	}
	m.millisSinceEpoch = timestamp
	m.val = val
	return nil
}

func (m *gaugeInt64) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeVarInt(m.millisSinceEpoch, &buf)
	coder.EncodeVarInt(m.val, &buf)
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_LATEST_INT64_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

type gaugeFloat64 struct {
	millisSinceEpoch int64
	val              float64
}

func (m *gaugeFloat64) accumulate(pyld []byte) error {
	buf := bytes.NewBuffer(pyld)

	timestamp, err := coder.DecodeVarInt(buf)
	if err != nil {
		return err
	}
	if m.millisSinceEpoch > timestamp {
		// Drop values that are older than what we have already.
		return nil
	}
	val, err := coder.DecodeDouble(buf)
	if err != nil {
		return err
	}
	m.millisSinceEpoch = timestamp
	m.val = val
	return nil
}

func (m *gaugeFloat64) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeVarInt(m.millisSinceEpoch, &buf)
	coder.EncodeDouble(m.val, &buf)
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_LATEST_DOUBLE_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

type stringSet struct {
	set map[string]struct{}
}

func (m *stringSet) accumulate(pyld []byte) error {
	buf := bytes.NewBuffer(pyld)

	n, err := coder.DecodeInt32(buf)
	if err != nil {
		return err
	}
	// Assume it's a fixed iterator size.
	for i := int32(0); i < n; i++ {
		val, err := coder.DecodeStringUTF8(buf)
		if err != nil {
			return err
		}
		m.set[val] = struct{}{}
	}
	return nil
}

func (m *stringSet) toProto(key metricKey) *pipepb.MonitoringInfo {
	var buf bytes.Buffer
	coder.EncodeInt32(int32(len(m.set)), &buf)
	for k := range m.set {
		coder.EncodeStringUTF8(k, &buf)
	}
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_SET_STRING_TYPE),
		Payload: buf.Bytes(),
		Labels:  key.Labels(),
	}
}

const defaultBoundedTrieBound int32 = 100

type boundedTrieNode struct {
	children  map[string]*boundedTrieNode
	truncated bool
	// size is the number of leaf or truncated paths in this subtree.
	size int
}

func boundedTrieNodeFromProto(p *pipepb.BoundedTrieNode) *boundedTrieNode {
	if p.GetTruncated() {
		return &boundedTrieNode{truncated: true, size: 1}
	}
	if len(p.GetChildren()) == 0 {
		return &boundedTrieNode{size: 1}
	}
	children := make(map[string]*boundedTrieNode, len(p.GetChildren()))
	size := 0
	for k, child := range p.GetChildren() {
		c := boundedTrieNodeFromProto(child)
		children[k] = c
		size += c.size
	}
	return &boundedTrieNode{
		children: children,
		size:     size,
	}
}

func (n *boundedTrieNode) toProto() *pipepb.BoundedTrieNode {
	if n.truncated {
		return &pipepb.BoundedTrieNode{Truncated: true}
	}
	if len(n.children) == 0 {
		return &pipepb.BoundedTrieNode{}
	}
	children := make(map[string]*pipepb.BoundedTrieNode, len(n.children))
	for k, child := range n.children {
		children[k] = child.toProto()
	}
	return &pipepb.BoundedTrieNode{Children: children}
}

func (n *boundedTrieNode) add(segments []string) int {
	if n.truncated || len(segments) == 0 {
		return 0
	}
	wasEmpty := len(n.children) == 0
	if n.children == nil {
		n.children = make(map[string]*boundedTrieNode)
	}
	head := segments[0]
	child, ok := n.children[head]
	delta := 0
	if !ok {
		child = &boundedTrieNode{size: 1}
		n.children[head] = child
		if !wasEmpty {
			delta = 1
		}
	}
	if len(segments) > 1 {
		delta += child.add(segments[1:])
	}
	n.size += delta
	return delta
}

func (n *boundedTrieNode) merge(other *boundedTrieNode) int {
	if n.truncated {
		return 0
	}
	if other.truncated {
		delta := 1 - n.size
		n.truncated = true
		n.children = nil
		n.size = 1
		return delta
	}
	if len(other.children) == 0 {
		return 0
	}
	if len(n.children) == 0 {
		n.children = other.children
		delta := other.size - n.size
		n.size = other.size
		return delta
	}
	delta := 0
	for prefix, otherChild := range other.children {
		if child, ok := n.children[prefix]; ok {
			delta += child.merge(otherChild)
		} else {
			n.children[prefix] = otherChild
			delta += otherChild.size
		}
	}
	n.size += delta
	return delta
}

// trim collapses the largest child subtree to reduce size.
func (n *boundedTrieNode) trim() int {
	if len(n.children) == 0 {
		return 0
	}
	var maxKey string
	var maxChild *boundedTrieNode
	for k, child := range n.children {
		if maxChild == nil || child.size > maxChild.size || (child.size == maxChild.size && k < maxKey) {
			maxKey = k
			maxChild = child
		}
	}
	var delta int
	if maxChild.size == 1 {
		delta = 1 - n.size
		n.truncated = true
		n.children = nil
	} else {
		delta = maxChild.trim()
	}
	n.size += delta
	return delta
}

type boundedTrie struct {
	bound     int32
	singleton []string
	root      *boundedTrieNode
}

func (m *boundedTrie) trimToBound() {
	for m.root != nil && m.root.size > int(m.bound) {
		if m.root.trim() == 0 {
			break
		}
	}
}

func (m *boundedTrie) accumulate(pyld []byte) error {
	var incoming pipepb.BoundedTrie
	if err := proto.Unmarshal(pyld, &incoming); err != nil {
		return err
	}
	inBound := incoming.GetBound()
	if inBound <= 0 {
		inBound = defaultBoundedTrieBound
	}
	if incoming.GetRoot() == nil && len(incoming.GetSingleton()) == 0 {
		if m.root == nil && len(m.singleton) == 0 {
			if m.bound == 0 {
				m.bound = inBound
			} else {
				m.bound = ordMin(m.bound, inBound)
			}
		}
		return nil
	}
	if m.root == nil && len(m.singleton) == 0 {
		m.bound = inBound
		if incoming.GetRoot() != nil {
			m.root = boundedTrieNodeFromProto(incoming.GetRoot())
			m.trimToBound()
		} else {
			m.singleton = slices.Clone(incoming.GetSingleton())
		}
		return nil
	}
	m.bound = ordMin(m.bound, inBound)
	if m.root == nil && incoming.GetRoot() == nil && slices.Equal(m.singleton, incoming.GetSingleton()) {
		return nil
	}
	if m.root == nil {
		m.root = &boundedTrieNode{size: 1}
		m.root.add(m.singleton)
		m.singleton = nil
	}
	if incoming.GetRoot() != nil {
		m.root.merge(boundedTrieNodeFromProto(incoming.GetRoot()))
	} else {
		m.root.add(incoming.GetSingleton())
	}
	m.trimToBound()
	return nil
}

func (m *boundedTrie) toProto(key metricKey) *pipepb.MonitoringInfo {
	bound := m.bound
	if bound <= 0 {
		bound = defaultBoundedTrieBound
	}
	pb := &pipepb.BoundedTrie{
		Bound: bound,
	}
	if m.root != nil {
		pb.Root = m.root.toProto()
	} else if len(m.singleton) > 0 {
		pb.Singleton = slices.Clone(m.singleton)
	}
	pyld, err := proto.MarshalOptions{Deterministic: true}.Marshal(pb)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal BoundedTrie metric %v: %v", key, err))
	}
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_BOUNDED_TRIE_TYPE),
		Payload: pyld,
		Labels:  key.Labels(),
	}
}

type histogramInt64 struct {
	count         int64
	bucketOptions *pipepb.HistogramValue_BucketOptions
	bucketCounts  []int64
}

func histogramNumBuckets(opts *pipepb.HistogramValue_BucketOptions) (int, bool) {
	if opts == nil {
		return 0, false
	}
	switch bt := opts.GetBucketType().(type) {
	case *pipepb.HistogramValue_BucketOptions_Linear_:
		if bt.Linear == nil || bt.Linear.GetNumberOfBuckets() <= 0 || bt.Linear.GetWidth() <= 0 ||
			math.IsNaN(bt.Linear.GetWidth()) || math.IsInf(bt.Linear.GetWidth(), 0) ||
			math.IsNaN(bt.Linear.GetStart()) || math.IsInf(bt.Linear.GetStart(), 0) {
			return 0, false
		}
		return int(bt.Linear.GetNumberOfBuckets()), true
	case *pipepb.HistogramValue_BucketOptions_Exponential:
		if bt.Exponential == nil || bt.Exponential.GetNumberOfBuckets() <= 0 ||
			bt.Exponential.GetScale() < -3 || bt.Exponential.GetScale() > 3 {
			return 0, false
		}
		return int(bt.Exponential.GetNumberOfBuckets()), true
	default:
		return 0, false
	}
}

func bucketOptionsEqual(a, b *pipepb.HistogramValue_BucketOptions) bool {
	if a == nil || b == nil {
		return false
	}
	switch at := a.GetBucketType().(type) {
	case *pipepb.HistogramValue_BucketOptions_Linear_:
		bt, ok := b.GetBucketType().(*pipepb.HistogramValue_BucketOptions_Linear_)
		if !ok || at.Linear == nil || bt.Linear == nil {
			return false
		}
		return at.Linear.GetNumberOfBuckets() == bt.Linear.GetNumberOfBuckets() &&
			at.Linear.GetWidth() == bt.Linear.GetWidth() &&
			at.Linear.GetStart() == bt.Linear.GetStart()
	case *pipepb.HistogramValue_BucketOptions_Exponential:
		bt, ok := b.GetBucketType().(*pipepb.HistogramValue_BucketOptions_Exponential)
		if !ok || at.Exponential == nil || bt.Exponential == nil {
			return false
		}
		return at.Exponential.GetNumberOfBuckets() == bt.Exponential.GetNumberOfBuckets() &&
			at.Exponential.GetScale() == bt.Exponential.GetScale()
	default:
		return false
	}
}

func (m *histogramInt64) accumulate(pyld []byte) error {
	var incoming pipepb.HistogramValue
	if err := proto.Unmarshal(pyld, &incoming); err != nil {
		return err
	}
	opts := incoming.GetBucketOptions()
	inCounts := incoming.GetBucketCounts()
	numBuckets, ok := histogramNumBuckets(opts)
	if !ok {
		if incoming.GetCount() == 0 && len(inCounts) == 0 && (opts == nil || opts.GetBucketType() == nil) {
			return nil
		}
		slog.Warn("ignoring histogram update with missing or invalid bucket options")
		return nil
	}
	if len(inCounts) > numBuckets {
		slog.Warn("ignoring histogram update with bucket counts exceeding number of buckets")
		return nil
	}
	if incoming.GetCount() < 0 || slices.ContainsFunc(inCounts, func(c int64) bool { return c < 0 }) {
		slog.Warn("ignoring histogram update with negative counts")
		return nil
	}
	if m.bucketOptions == nil {
		m.bucketOptions = proto.Clone(opts).(*pipepb.HistogramValue_BucketOptions)
	} else if !bucketOptionsEqual(m.bucketOptions, opts) {
		slog.Warn("ignoring histogram update with mismatched bucket options")
		return nil
	}
	m.count += incoming.GetCount()
	if len(inCounts) > len(m.bucketCounts) {
		extended := make([]int64, len(inCounts))
		copy(extended, m.bucketCounts)
		m.bucketCounts = extended
	}
	for i, c := range inCounts {
		m.bucketCounts[i] += c
	}
	return nil
}

func (m *histogramInt64) toProto(key metricKey) *pipepb.MonitoringInfo {
	if m.bucketOptions == nil {
		return nil
	}
	pb := &pipepb.HistogramValue{
		Count:         proto.Int64(m.count),
		BucketOptions: proto.Clone(m.bucketOptions).(*pipepb.HistogramValue_BucketOptions),
		BucketCounts:  slices.Clone(m.bucketCounts),
	}
	pyld, err := proto.MarshalOptions{Deterministic: true}.Marshal(pb)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal HistogramValue metric %v: %v", key, err))
	}
	return &pipepb.MonitoringInfo{
		Urn:     key.Urn(),
		Type:    getMetTyp(pipepb.MonitoringInfoTypeUrns_HISTOGRAM),
		Payload: pyld,
		Labels:  key.Labels(),
	}
}

type durability int

const (
	tentative = durability(iota)
	committed
)

type metricAccumulator interface {
	accumulate([]byte) error
	// TODO, maybe just the payload, and another method for its type urn,
	// Since they're all the same except for the payloads and type urn.
	toProto(key metricKey) *pipepb.MonitoringInfo
}

type accumFactory func() metricAccumulator

type metricKey interface {
	Urn() string
	Labels() map[string]string
}

type userMetricKey struct {
	urn, ptransform, namespace, name string
}

func (k userMetricKey) Urn() string {
	return k.urn
}

func (k userMetricKey) Labels() map[string]string {
	return map[string]string{
		"PTRANSFORM": k.ptransform,
		"NAMESPACE":  k.namespace,
		"NAME":       k.name,
	}
}

type pcollectionKey struct {
	urn, pcollection string
}

func (k pcollectionKey) Urn() string {
	return k.urn
}

func (k pcollectionKey) Labels() map[string]string {
	return map[string]string{
		"PCOLLECTION": k.pcollection,
	}
}

type ptransformKey struct {
	urn, ptransform string
}

func (k ptransformKey) Urn() string {
	return k.urn
}

func (k ptransformKey) Labels() map[string]string {
	return map[string]string{
		"PTRANSFORM": k.ptransform,
	}
}

type apiRequestKey struct {
	urn, service, method, resource, ptransform, status string
}

func (k apiRequestKey) Urn() string {
	return k.urn
}

func (k apiRequestKey) Labels() map[string]string {
	return map[string]string{
		"PTRANSFORM": k.ptransform,
		"SERVICE":    k.service,
		"METHOD":     k.method,
		"RESOURCE":   k.resource,
		"STATUS":     k.status,
	}
}

type apiRequestLatenciesKey struct {
	urn, service, method, resource, ptransform string
}

func (k apiRequestLatenciesKey) Urn() string {
	return k.urn
}

func (k apiRequestLatenciesKey) Labels() map[string]string {
	return map[string]string{
		"PTRANSFORM": k.ptransform,
		"SERVICE":    k.service,
		"METHOD":     k.method,
		"RESOURCE":   k.resource,
	}
}

type metricsStore struct {
	mu     sync.Mutex
	accums [2]map[metricKey]metricAccumulator

	shortIDsToKeys      map[string]metricKey
	unprocessedPayloads [2]map[string][][]byte
}

func (m *metricsStore) AddShortIDs(resp *fnpb.MonitoringInfosMetadataResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.shortIDsToKeys == nil {
		m.shortIDsToKeys = map[string]metricKey{}
	}

	mis := resp.GetMonitoringInfo()
	for short, mi := range mis {
		if _, ok := m.shortIDsToKeys[short]; ok {
			continue
		}
		urn := mi.GetUrn()
		ops, ok := mUrn2Ops[urn]
		if !ok {
			slog.Debug("unknown metrics urn", slog.String("shortID", short), slog.String("urn", urn), slog.String("type", mi.Type))
			for d := range m.unprocessedPayloads {
				delete(m.unprocessedPayloads[d], short)
			}
			continue
		}
		m.shortIDsToKeys[short] = ops.keyFn(urn, mi.GetLabels())
	}
	for d, unprocessed := range m.unprocessedPayloads {
		for short, payloads := range unprocessed {
			key, ok := m.shortIDsToKeys[short]
			if !ok {
				continue
			}
			for _, payload := range payloads {
				m.accumulatePayload(durability(d), key, payload)
			}
			delete(unprocessed, short)
		}
	}
}

func (m *metricsStore) accumulatePayload(d durability, key metricKey, payload []byte) (metricAccumulator, bool) {
	if m.accums[d] == nil {
		m.accums[d] = map[metricKey]metricAccumulator{}
	}
	accums := m.accums[d]
	a, ok := accums[key]
	if !ok || d == tentative {
		ops, ok := mUrn2Ops[key.Urn()]
		if !ok {
			slog.Debug("unknown metrics urn", slog.String("urn", key.Urn()))
			return nil, false
		}
		a = ops.newAccum()
	}
	if err := a.accumulate(payload); err != nil {
		panic(fmt.Sprintf("error decoding metrics %v: %+v\n\t%+v :%v", key.Urn(), key, a, err))
	}
	if h, ok := a.(*histogramInt64); ok && h.bucketOptions == nil {
		return nil, false
	}
	accums[key] = a
	return a, true
}

func (m *metricsStore) contributeMetrics(d durability, mdata map[string][]byte) (map[string]int64, []string) {
	var index, totalCount int64
	if m.unprocessedPayloads[d] == nil {
		m.unprocessedPayloads[d] = map[string][][]byte{}
	}
	var missingShortIDs []string
	for short, payload := range mdata {
		key, ok := m.shortIDsToKeys[short]
		if !ok {
			missingShortIDs = append(missingShortIDs, short)
			copied := bytes.Clone(payload)
			switch d {
			case committed:
				m.unprocessedPayloads[d][short] = append(m.unprocessedPayloads[d][short], copied)
			case tentative:
				// Progress updates send snapshots, so keep only the latest payload.
				m.unprocessedPayloads[d][short] = [][]byte{copied}
			}
			continue
		}
		a, ok := m.accumulatePayload(d, key, payload)
		if !ok {
			continue
		}
		switch u := key.Urn(); u {
		case "beam:metric:data_channel:read_index:v1":
			index = a.(*sumInt64).sum // There should only be one of these per progress response.
		case "beam:metric:element_count:v1":
			totalCount += a.(*sumInt64).sum
		}
	}
	return map[string]int64{
		"index":      index,
		"totalCount": totalCount,
	}, missingShortIDs
}

func (m *metricsStore) ContributeTentativeMetrics(payloads *fnpb.ProcessBundleProgressResponse) (map[string]int64, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.contributeMetrics(tentative, payloads.GetMonitoringData())
}

func (m *metricsStore) ContributeFinalMetrics(payloads *fnpb.ProcessBundleResponse) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, unknownIDs := m.contributeMetrics(committed, payloads.GetMonitoringData())
	return unknownIDs
}

func (m *metricsStore) Results(d durability) []*pipepb.MonitoringInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	infos := make([]*pipepb.MonitoringInfo, 0, len(m.accums[d]))
	for key, accum := range m.accums[d] {
		if info := accum.toProto(key); info != nil {
			infos = append(infos, info)
		}
	}
	return infos
}
