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

package internal

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/coder"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/exec"
	pipepb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/pipeline_v1"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism/internal/engine"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism/internal/jobservices"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism/internal/urns"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestRunnerFlattenCompletesWithoutWorkerProgress(t *testing.T) {
	// With the old select loop an immediately ready progress tick could race
	// with the ready completion channels. Exercise that selection repeatedly.
	for i := range 32 {
		t.Run(strconv.Itoa(i), checkRunnerFlattenCompletes)
	}
}

func checkRunnerFlattenCompletes(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	em := engine.NewElementManager(engine.Config{})
	em.AddStage("impulse", nil, []string{"input"}, nil)
	em.AddStage("flatten", []string{"input"}, []string{"output"}, nil)
	em.AddStage("sink", []string{"output"}, nil, nil)
	em.Impulse("impulse")
	var nextID int
	bundles := em.Bundles(ctx, cancel, func() string {
		nextID++
		return strconv.Itoa(nextID)
	})
	bundle, ok := <-bundles
	if !ok || bundle.StageID != "flatten" {
		t.Fatalf("first bundle = %v, want flatten", bundle)
	}

	bytesSpec := &pipepb.Coder{Spec: &pipepb.FunctionSpec{Urn: urns.CoderBytes}}
	info := engine.PColInfo{
		WDec: exec.MakeWindowDecoder(coder.NewGlobalWindow()),
		WEnc: exec.MakeWindowEncoder(coder.NewGlobalWindow()),
		EDec: pullDecoder(bytesSpec, nil),
	}
	s := &stage{
		ID:              "flatten",
		transforms:      []string{"flatten"},
		exe:             &runner{},
		inputInfo:       info,
		OutputsToCoders: map[string]engine.PColInfo{"output": info},
	}
	s.baseProgTick.Store(time.Nanosecond)
	comps := &pipepb.Components{Transforms: map[string]*pipepb.PTransform{
		"flatten": {
			Spec:    &pipepb.FunctionSpec{Urn: urns.TransformFlatten},
			Inputs:  map[string]string{"in": "input"},
			Outputs: map[string]string{"out": "output"},
		},
	}}
	want := em.InputForBundle(bundle, info)
	if err := s.Execute(ctx, &jobservices.Job{}, nil, comps, em, bundle); err != nil {
		t.Fatalf("Execute runner-owned Flatten: %v", err)
	}
	sink, ok := <-bundles
	if !ok || sink.StageID != "sink" {
		t.Fatalf("downstream bundle = %v, want sink", sink)
	}
	if diff := cmp.Diff(want, em.InputForBundle(sink, info)); diff != "" {
		t.Errorf("Flatten output (-want +got):\n%s", diff)
	}
	em.PersistBundle(sink, nil, engine.TentativeData{}, info, engine.Residuals{})
}

func TestHandleReshuffle(t *testing.T) {
	h := &runner{
		config: RunnerCharacteristic{
			SDKReshuffle: false,
		},
	}

	comps := &pipepb.Components{
		Transforms: map[string]*pipepb.PTransform{
			"reshuffle": {
				UniqueName: "reshuffle",
				Inputs: map[string]string{
					"in": "pcol_in",
				},
				Outputs: map[string]string{
					"out": "pcol_out",
				},
				Subtransforms: []string{"sub_1"},
			},
			"sub_1": {
				UniqueName:    "sub_1",
				Subtransforms: []string{"sub_2"},
			},
			"sub_2": {
				UniqueName: "sub_2",
			},
			"consumer": {
				UniqueName: "consumer",
				Inputs: map[string]string{
					"in": "pcol_out",
				},
			},
		},
	}

	got := h.handleReshuffle("reshuffle", comps.GetTransforms()["reshuffle"], comps)

	want := prepareResult{
		SubbedComps:   nil,
		RemovedLeaves: []string{"sub_1", "sub_2"},
		ForcedRoots:   []string{"consumer"},
	}

	if d := cmp.Diff(want, got, protocmp.Transform()); d != "" {
		t.Errorf("handleReshuffle() diff (-want, +got):\n%v", d)
	}

	// Verify that the consumer's input has been remapped to the input of the reshuffle
	gotInput := comps.GetTransforms()["consumer"].GetInputs()["in"]
	if gotInput != "pcol_in" {
		t.Errorf("consumer input got %q, want %q", gotInput, "pcol_in")
	}
}
