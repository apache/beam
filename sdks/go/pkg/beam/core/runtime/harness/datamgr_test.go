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

package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/coder"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	beamruntime "github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/exec"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/graphx"
	v1pb "github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/graphx/v1"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/timers"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/typex"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/util/protox"
	fnpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/fnexecution_v1"
	pipepb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/pipeline_v1"
	"google.golang.org/grpc"
)

const extraData = 2

// fakeDataClient attempts to mimic the semantics of a GRPC stream
// and also permit configurability.
type fakeDataClient struct {
	t              *testing.T
	done           chan bool
	calls          int
	err            error
	skipFirstError bool
	isLastCall     int

	blocked sync.Mutex // Prevent data from being read by the gotourtinr.
}

func (f *fakeDataClient) Recv() (*fnpb.Elements, error) {
	f.blocked.Lock()
	defer f.blocked.Unlock()

	f.calls++
	data := []byte{1, 2, 3, 4, 1, 2, 3, 4}
	elemData := fnpb.Elements_Data{
		InstructionId: "inst_ref",
		Data:          data,
		TransformId:   "ptr",
	}
	if f.isLastCall == f.calls {
		elemData.IsLast = true
	}

	msg := fnpb.Elements{}

	// Send extraData more than the number of elements buffered in the channel.
	for i := 0; i < bufElements+extraData; i++ {
		msg.Data = append(msg.Data, &elemData)
	}

	// The first two calls fill up the buffer completely to stimulate the deadlock
	// The third call ends the data stream normally.
	// Subsequent calls return no data.
	switch f.calls {
	case 1:
		return &msg, f.err
	case 2:
		return &msg, f.err
	case 3:
		elemData.Data = []byte{}
		msg.Data = []*fnpb.Elements_Data{&elemData}
		// Broadcasting done here means that this code providing messages
		// has not been blocked by the bug blocking the dataReader
		// from getting more messages.
		return &msg, f.err
	default:
		f.done <- true
		return nil, io.EOF
	}
}

func (f *fakeDataClient) Send(*fnpb.Elements) error {
	// We skip errors on the first call to test that  errors can be returned
	// on the sentinel value send in dataWriter.Close
	// Otherwise, we return an io.EOF similar to semantics documented
	// in https://pkg.go.dev/google.golang.org/grpc#ClientConn.NewStream
	if f.skipFirstError && f.err != nil {
		f.skipFirstError = false
		return nil
	} else if f.err != nil {
		return io.EOF
	}
	return nil
}

type fakeChanClient struct {
	ch  chan *fnpb.Elements
	err error
}

func (f *fakeChanClient) Recv() (*fnpb.Elements, error) {
	e, ok := <-f.ch
	if !ok {
		return nil, f.err
	}
	return e, nil
}

func (f *fakeChanClient) Send(e *fnpb.Elements) error {
	f.ch <- e
	return nil
}

func (f *fakeChanClient) Close() {
	f.err = io.EOF
	close(f.ch)
}

func (f *fakeChanClient) CloseWith(err error) {
	f.err = err
	close(f.ch)
}

type twoTimersFn struct {
	Flush        timers.ProcessingTime
	End          timers.EventTime
	WantEndTimer bool
	gotEndTimer  bool
}

func (*twoTimersFn) ProcessElement(timers.Provider, int64, int64) {}

func (fn *twoTimersFn) OnTimer(_ timers.Provider, key int64, timer timers.Context) error {
	if timer.Family != fn.End.Family || key != 42 || fn.gotEndTimer {
		return fmt.Errorf("unexpected timer for key %d, family %q", key, timer.Family)
	}
	fn.gotEndTimer = true
	return nil
}

func (fn *twoTimersFn) FinishBundle() error {
	if fn.gotEndTimer != fn.WantEndTimer {
		return fmt.Errorf("end timer fired = %v, want %v", fn.gotEndTimer, fn.WantEndTimer)
	}
	return nil
}

func init() {
	beamruntime.RegisterType(reflect.TypeOf(twoTimersFn{}))
}

func timerBundleDescriptor(t *testing.T, wantEndTimer bool) *fnpb.ProcessBundleDescriptor {
	t.Helper()
	fn, err := graph.NewDoFn(&twoTimersFn{
		Flush:        timers.InProcessingTime("flush"),
		End:          timers.InEventTime("end"),
		WantEndTimer: wantEndTimer,
	})
	if err != nil {
		t.Fatal(err)
	}
	edge, err := graphx.EncodeMultiEdge(&graph.MultiEdge{Op: graph.ParDo, DoFn: fn})
	if err != nil {
		t.Fatal(err)
	}
	desc := validDescriptor(t)
	desc.TimerApiServiceDescriptor = &pipepb.ApiServiceDescriptor{Url: "hostname:port"}
	desc.Coders["kv"] = &pipepb.Coder{
		Spec: &pipepb.FunctionSpec{Urn: "beam:coder:kv:v1"}, ComponentCoderIds: []string{"c2", "c2"},
	}
	desc.Coders["c1"].ComponentCoderIds[0] = "kv"
	desc.Coders["timer"] = &pipepb.Coder{
		Spec: &pipepb.FunctionSpec{Urn: "beam:coder:timer:v1"}, ComponentCoderIds: []string{"c2", "c3"},
	}
	payload := protox.MustEncodeBase64(&v1pb.TransformPayload{Urn: graphx.URNDoFn, Edge: edge})
	desc.Transforms["sink"].Spec = &pipepb.FunctionSpec{
		Urn: graphx.URNParDo,
		Payload: protox.MustEncode(&pipepb.ParDoPayload{
			DoFn: &pipepb.FunctionSpec{Urn: graphx.URNDoFn, Payload: []byte(payload)},
			TimerFamilySpecs: map[string]*pipepb.TimerFamilySpec{
				"flush": {TimerFamilyCoderId: "timer", TimeDomain: pipepb.TimeDomain_PROCESSING_TIME},
				"end":   {TimerFamilyCoderId: "timer", TimeDomain: pipepb.TimeDomain_EVENT_TIME},
			},
		}),
	}
	return desc
}

func TestBundleTimerFamilies(t *testing.T) {
	lastTimer := func(transform, family string) *fnpb.Elements_Timers {
		return &fnpb.Elements_Timers{InstructionId: "inst", TransformId: transform, TimerFamilyId: family, IsLast: true}
	}
	for _, test := range []struct {
		name            string
		beforeRead      bool
		secondTransform bool
		withEndTimer    bool
	}{
		{name: "all streams end before read", beforeRead: true},
		{name: "last family ends after read"},
		{name: "only the last family fires", withEndTimer: true},
		{name: "same families on two transforms", secondTransform: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			desc := timerBundleDescriptor(t, test.withEndTimer)
			msg := &fnpb.Elements{
				Data:   []*fnpb.Elements_Data{{InstructionId: "inst", TransformId: "source", IsLast: true}},
				Timers: []*fnpb.Elements_Timers{lastTimer("sink", "flush")},
			}
			if test.secondTransform {
				desc.Transforms["other"] = desc.Transforms["sink"]
				msg.Timers = append(msg.Timers, lastTimer("other", "flush"), lastTimer("other", "end"))
			}
			last := lastTimer("sink", "end")
			if test.withEndTimer {
				timer := exec.TimerRecv{
					Key:     &exec.FullValue{Elm: int64(42)},
					Windows: window.SingleGlobalWindow,
					Pane:    typex.NoFiringPane(),
				}
				var buf bytes.Buffer
				enc := exec.MakeElementEncoder(coder.NewT(coder.NewVarInt(), coder.NewGlobalWindow()))
				if err := enc.Encode(&exec.FullValue{Elm: timer}, &buf); err != nil {
					t.Fatal(err)
				}
				last.Timers = buf.Bytes()
			}
			plan, err := exec.UnmarshalPlan(desc, nil)
			if err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				client := &fakeChanClient{ch: make(chan *fnpb.Elements)}
				defer client.Close()
				ch := makeDataChannel(ctx, "id", client, cancel)
				mgr := &DataChannelManager{ports: map[string]*DataChannel{desc.GetTimerApiServiceDescriptor().GetUrl(): ch}}
				data := NewScopedDataManager(mgr, "inst")
				if test.beforeRead {
					msg.Timers = append(msg.Timers, last)
					client.Send(msg)
					synctest.Wait()
				}
				done := make(chan error, 1)
				go func() { done <- plan.Execute(ctx, "inst", exec.DataContext{Data: data}) }()
				synctest.Wait()
				if !test.beforeRead {
					client.Send(msg)
					synctest.Wait()
					select {
					case err := <-done:
						t.Fatalf("bundle ended before the last timer family, err = %v", err)
					default:
					}
					client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{last}})
					synctest.Wait()
				}
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				default:
					t.Fatal("bundle blocked after data and all timer families ended")
				}
			})
		})
	}
}

func TestElementChan(t *testing.T) {
	const instID = "inst_ref"
	dataID := "dataTransform"
	timerID := "timerTransform"
	timerFamily := "timerFamily"
	setupClient := func(t *testing.T) (context.Context, *fakeChanClient, *DataChannel) {
		t.Helper()
		client := &fakeChanClient{ch: make(chan *fnpb.Elements, bufElements)}
		ctx, cancelFn := context.WithCancel(context.Background())
		t.Cleanup(cancelFn)
		t.Cleanup(func() { client.Close() })

		c := makeDataChannel(ctx, "id", client, cancelFn)
		return ctx, client, c
	}
	drainAndSum := func(t *testing.T, elms <-chan exec.Elements) (sum, count int) {
		t.Helper()
		for e := range elms { // only exits if data channel is closed.
			if len(e.Data) != 0 {
				sum += int(e.Data[0])
				count++
			}
			if len(e.Timers) != 0 {
				if e.TimerFamilyID != timerFamily {
					t.Errorf("timer received without family set: %v, state= sum %v, count %v", e, sum, count)
				}
				sum += int(e.Timers[0])
				count++
			}
		}
		return sum, count
	}

	timerElm := func(val byte, isLast bool) *fnpb.Elements_Timers {
		return &fnpb.Elements_Timers{InstructionId: instID, TransformId: timerID, Timers: []byte{val}, IsLast: isLast, TimerFamilyId: timerFamily}
	}
	dataElm := func(val byte, isLast bool) *fnpb.Elements_Data {
		return &fnpb.Elements_Data{InstructionId: instID, TransformId: dataID, Data: []byte{val}, IsLast: isLast}
	}
	noTimerElm := func() *fnpb.Elements_Timers {
		return &fnpb.Elements_Timers{InstructionId: instID, TransformId: timerID, Timers: []byte{}, IsLast: true}
	}
	noDataElm := func() *fnpb.Elements_Data {
		return &fnpb.Elements_Data{InstructionId: instID, TransformId: dataID, Data: []byte{}, IsLast: true}
	}
	openChan := func(ctx context.Context, t *testing.T, c *DataChannel, timers ...string) <-chan exec.Elements {
		t.Helper()
		runtime.Gosched() // Encourage the "read" goroutine to schedule before this call, if necessary.
		elms, err := c.OpenElementChan(ctx, dataID, instID, timers)
		if err != nil {
			t.Errorf("Unexpected error from OpenElementChan(%v, %v, nil): %v", dataID, instID, err)
		}
		return elms
	}

	// Most Cases
	tests := []struct {
		name               string
		sequenceFn         func(context.Context, *testing.T, *fakeChanClient, *DataChannel) <-chan exec.Elements
		wantSum, wantCount int
	}{
		{
			name: "ReadThenData_singleRecv",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				elms := openChan(ctx, t, c)
				client.Send(&fnpb.Elements{
					Data: []*fnpb.Elements_Data{
						dataElm(1, false),
						dataElm(2, false),
						dataElm(3, true),
					},
				})
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "ReadThenData_multipleRecv",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				elms := openChan(ctx, t, c)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(1, false)}})
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(2, false)}})
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(3, true)}})
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "ReadThenNoData",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				elms := openChan(ctx, t, c)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})
				return elms
			},
			wantSum: 0, wantCount: 0,
		}, {
			name: "NoDataThenRead",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})
				elms := openChan(ctx, t, c)
				return elms
			},
			wantSum: 0, wantCount: 0,
		}, {
			name: "NoDataInstEndsThenRead",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})
				c.removeInstruction(instID)
				elms := openChan(ctx, t, c)
				return elms
			},
			wantSum: 0, wantCount: 0,
		}, {
			name: "ReadThenDataAndTimers",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				elms := openChan(ctx, t, c, timerID)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(1, false)}})
				client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{timerElm(2, true)}})
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(3, true)}})
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "AllDataAndTimersThenRead",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(1, false)}})
				client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{timerElm(2, true)}})
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(3, true)}})
				elms := openChan(ctx, t, c, timerID)
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "DataThenReaderThenLast",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{
					Data: []*fnpb.Elements_Data{
						dataElm(1, false),
						dataElm(2, false),
					},
				})
				elms := openChan(ctx, t, c)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(3, true)}})
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "PartialTimersAllDataReadThenLastTimer",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{
					Timers: []*fnpb.Elements_Timers{
						timerElm(1, false),
						timerElm(2, false),
					},
				})
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})

				elms := openChan(ctx, t, c, timerID)
				client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{timerElm(3, true)}})

				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "AllTimerThenReaderThenDataClose",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{
					Timers: []*fnpb.Elements_Timers{
						timerElm(1, false),
						timerElm(2, false),
						timerElm(3, true),
					},
				})

				elms := openChan(ctx, t, c, timerID)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})

				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "NoTimersThenReaderThenNoData",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{noTimerElm()}})
				elms := openChan(ctx, t, c, timerID)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{noDataElm()}})
				return elms
			},
			wantSum: 0, wantCount: 0,
		}, {
			name: "SomeTimersThenReaderThenAData",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{Timers: []*fnpb.Elements_Timers{timerElm(1, false), timerElm(2, true)}})
				elms := openChan(ctx, t, c, timerID)
				client.Send(&fnpb.Elements{Data: []*fnpb.Elements_Data{dataElm(3, true)}})
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "SomeTimersAndADataThenReader",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{
					Timers: []*fnpb.Elements_Timers{timerElm(1, false), timerElm(2, true)},
					Data:   []*fnpb.Elements_Data{dataElm(3, true)},
				})
				elms := openChan(ctx, t, c, timerID)
				return elms
			},
			wantSum: 6, wantCount: 3,
		}, {
			name: "PartialReadThenEndInstruction",
			sequenceFn: func(ctx context.Context, t *testing.T, client *fakeChanClient, c *DataChannel) <-chan exec.Elements {
				client.Send(&fnpb.Elements{
					Data: []*fnpb.Elements_Data{
						dataElm(1, false),
						dataElm(2, false),
					},
				})
				elms := openChan(ctx, t, c)
				var sum int
				e := <-elms
				sum += int(e.Data[0])
				e = <-elms
				sum += int(e.Data[0])

				if got, want := sum, 3; got != want {
					t.Errorf("got sum %v, want sum %v", got, want)
				}

				// Simulate a split, where the remaining buffer wouldn't be read further, and the instruction ends.
				c.removeInstruction(instID)

				// Instruction is ended, so further data for this instruction is ignored.
				client.Send(&fnpb.Elements{
					Data: []*fnpb.Elements_Data{
						dataElm(3, false),
						dataElm(4, true),
					},
				})

				elms = openChan(ctx, t, c)
				return elms
			},
			wantSum: 0, wantCount: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, client, c := setupClient(t)
			elms := test.sequenceFn(ctx, t, client, c)
			sum, count := drainAndSum(t, elms)
			if wantSum, wantCount := test.wantSum, test.wantCount; sum != wantSum || count != wantCount {
				t.Errorf("got sum %v, count %v, want sum %v, count %v", sum, count, wantSum, wantCount)
			}
		})
	}
}

func BenchmarkElementChan(b *testing.B) {
	benches := []struct {
		size int
	}{
		{1},
		{10},
		{100},
		{1000},
		{10000},
	}

	for _, bench := range benches {
		b.Run(fmt.Sprintf("batchSize:%v", bench.size), func(b *testing.B) {
			client := &fakeChanClient{ch: make(chan *fnpb.Elements, bufElements)}
			ctx, cancelFn := context.WithCancel(context.Background())
			c := makeDataChannel(ctx, "id", client, cancelFn)

			const instID = "inst_ref"
			dataID := "dataTransform"
			elms, err := c.OpenElementChan(ctx, dataID, instID, nil)
			if err != nil {
				b.Errorf("Unexpected error from OpenElementChan(%v, %v, nil): %v", dataID, instID, err)
			}
			e := &fnpb.Elements_Data{InstructionId: instID, TransformId: dataID, Data: []byte{1}, IsLast: false}
			es := make([]*fnpb.Elements_Data, 0, bench.size)
			for i := 0; i < bench.size; i++ {
				es = append(es, e)
			}
			batch := &fnpb.Elements{Data: es}
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range elms {
				}
			}()
			// Batch elements sizes.
			for i := 0; i < b.N; i += bench.size {
				client.Send(batch)
			}
			client.Close()
			// Wait until we've consumed all sent batches.
			wg.Wait()
		})
	}
}

func TestDataChannelRemoveInstruction_dataAfterClose(t *testing.T) {
	done := make(chan bool, 1)
	client := &fakeDataClient{t: t, done: done}
	client.blocked.Lock()

	ctx, cancelFn := context.WithCancel(context.Background())
	c := makeDataChannel(ctx, "id", client, cancelFn)
	c.removeInstruction("inst_ref")

	client.blocked.Unlock()

	_, err := c.OpenElementChan(ctx, "ptr", "inst_ref", nil)
	if err != nil {
		t.Errorf("Unexpected error from read: %v,", err)
	}
}

func TestDataChannelRemoveInstruction_limitInstructionCap(t *testing.T) {
	done := make(chan bool, 1)
	client := &fakeDataClient{t: t, done: done}
	ctx, cancelFn := context.WithCancel(context.Background())
	c := makeDataChannel(ctx, "id", client, cancelFn)

	for i := 0; i < endedInstructionCap+10; i++ {
		instID := instructionID(fmt.Sprintf("inst_ref%d", i))
		c.OpenElementChan(ctx, "ptr", instID, nil)
		c.removeInstruction(instID)
	}
	if got, want := len(c.endedInstructions), endedInstructionCap; got != want {
		t.Errorf("unexpected len(endedInstructions) got %v, want %v,", got, want)
	}
}

func TestDataChannelTerminate_Writes(t *testing.T) {
	// The logging of channels closed is quite noisy for this test
	log.SetOutput(io.Discard)

	expectedError := fmt.Errorf("EXPECTED ERROR")

	instID := instructionID("inst_ref")
	tests := []struct {
		name   string
		caseFn func(t *testing.T, w io.WriteCloser, client *fakeDataClient, c *DataChannel) error
	}{
		{
			name: "onClose_Flush",
			caseFn: func(t *testing.T, w io.WriteCloser, client *fakeDataClient, c *DataChannel) error {
				return w.Close()
			},
		}, {
			name: "onClose_Sentinel",
			caseFn: func(t *testing.T, w io.WriteCloser, client *fakeDataClient, c *DataChannel) error {
				client.skipFirstError = true
				return w.Close()
			},
		}, {
			name: "onWrite",
			caseFn: func(t *testing.T, w io.WriteCloser, client *fakeDataClient, c *DataChannel) error {
				_, err := w.Write([]byte{'d', 'o', 'n', 'e'})
				return err
			},
		}, {
			name: "onInstructionEnd",
			caseFn: func(t *testing.T, w io.WriteCloser, client *fakeDataClient, c *DataChannel) error {
				c.removeInstruction(instID)
				return expectedError
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			done := make(chan bool, 1)
			client := &fakeDataClient{t: t, done: done, err: expectedError}
			ctx, cancelFn := context.WithCancel(context.Background())
			c := makeDataChannel(ctx, "id", client, cancelFn)

			w := c.OpenWrite(ctx, "ptr", instID)

			msg := []byte{'b', 'y', 't', 'e'}
			var bufSize int
			for bufSize+len(msg) <= chunkSize {
				bufSize += len(msg)
				n, err := w.Write(msg)
				if err != nil {
					t.Errorf("Unexpected error from write: %v, wrote %d bytes, after %d total bytes", err, n, bufSize)
				}
			}

			err := test.caseFn(t, w, client, c)

			if got, want := err, expectedError; err == nil || !strings.Contains(err.Error(), expectedError.Error()) {
				t.Errorf("Unexpected error: got %v, want %v", got, want)
			}
			// Verify that new readers return the same error for writes after stream termination.
			// TODO(lostluck) 2019.11.26: use the go 1.13 errors package to check this rather
			// than a strings.Contains check once testing infrastructure can use go 1.13.
			if n, err := c.OpenWrite(ctx, "ptr", instID).Write(msg); err != nil && !strings.Contains(err.Error(), expectedError.Error()) {
				t.Errorf("Unexpected error from write: got %v, want, %v read %d bytes.", err, expectedError, n)
			}
			select {
			case <-ctx.Done(): // Assert that the context must have been cancelled on write failures.
				return
			case <-time.After(time.Second * 5):
				t.Fatal("context wasn't cancelled")
			}
		})
	}
}

type teardownDataClient struct{ block chan struct{} }

func (f *teardownDataClient) Recv() (*fnpb.Elements, error) { <-f.block; return nil, io.EOF }
func (f *teardownDataClient) Send(*fnpb.Elements) error     { return nil }

func TestDataChannelManagerClose(t *testing.T) {
	m := &DataChannelManager{ports: map[string]*DataChannel{}}
	var cancelled [2]atomic.Bool
	var unblock sync.Once
	block := make(chan struct{})
	for i := 0; i < 2; i++ {
		i := i
		ch := makeDataChannel(context.Background(), "port", &teardownDataClient{block: block}, func() {
			cancelled[i].Store(true)
			unblock.Do(func() { close(block) })
		})
		ch.forceRecreate = func(string, error) {
			m.mu.Lock()
			_ = m.ports
			m.mu.Unlock()
		}
		m.ports["p"+string(rune('0'+i))] = ch
	}

	m.Close()

	for i := range cancelled {
		if !cancelled[i].Load() {
			t.Errorf("channel %d not cancelled", i)
		}
	}
	m.mu.Lock()
	left := m.ports
	m.mu.Unlock()
	if left != nil {
		t.Error("ports not cleared")
	}
	m.Close()
}

type eofOnSendClient struct {
	recvForever chan struct{}
}

func (c *eofOnSendClient) Send(*fnpb.Elements) error { return io.EOF }
func (c *eofOnSendClient) Recv() (*fnpb.Elements, error) {
	<-c.recvForever
	return nil, io.EOF
}

func TestDataWriterSendEOF(t *testing.T) {
	ch := &DataChannel{
		id:       "id",
		client:   &eofOnSendClient{recvForever: make(chan struct{})},
		cancelFn: func() {},
	}
	w := &dataWriter{ch: ch, id: clientID{ptransformID: "pt", instID: "inst"}}

	done := make(chan error, 1)
	go func() {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		done <- w.send(&fnpb.Elements{})
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("send succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("send blocked")
	}
}

func TestTimerWriterSendEOF(t *testing.T) {
	ch := &DataChannel{
		id:       "id",
		client:   &eofOnSendClient{recvForever: make(chan struct{})},
		cancelFn: func() {},
	}
	w := &timerWriter{ch: ch, id: clientID{ptransformID: "pt", instID: "inst"}, timerFamilyID: "fam"}

	done := make(chan error, 1)
	go func() {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		done <- w.send(&fnpb.Elements{})
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("send succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("send blocked")
	}
}

type failLastClient struct{ block chan struct{} }

func (f *failLastClient) Recv() (*fnpb.Elements, error) { <-f.block; return nil, io.EOF }
func (f *failLastClient) Send(e *fnpb.Elements) error {
	for _, d := range e.GetData() {
		if d.GetIsLast() {
			return errors.New("Unavailable")
		}
	}
	for _, tm := range e.GetTimers() {
		if tm.GetIsLast() {
			return errors.New("Unavailable")
		}
	}
	return nil
}

func TestDataWriter_Close(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &failLastClient{block: make(chan struct{})}
	defer close(client.block)
	c := makeDataChannel(ctx, "id", client, cancel)

	w := c.OpenWrite(ctx, "ptr", "inst1")
	if _, err := w.Write([]byte("element")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err == nil || !strings.Contains(err.Error(), "dataWriter[") {
		t.Fatalf("Close = %v, want dataWriter attribution", err)
	}
	tw := c.OpenTimerWrite(ctx, "ptr", "inst2", "family")
	if err := tw.Close(); err == nil || !strings.Contains(err.Error(), "timerWriter[") {
		t.Fatalf("timer Close = %v, want timerWriter attribution", err)
	}
}

// Production Open against closeInstruction.
// Flush holds ch.mu inside client.Send.
// Close takes m.mu and waits on ch.mu.
// Then the stream fails.
func TestDataChannelTerminate_recreate(t *testing.T) {
	hs := newHoldDataServer()
	lis := newStallListener(t)
	gs := grpc.NewServer()
	fnpb.RegisterBeamFnDataServer(gs, hs)
	go gs.Serve(lis)
	defer func() {
		lis.fail()
		gs.Stop()
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &DataChannelManager{}
	s := NewScopedDataManager(m, "inst1")
	w, err := s.OpenWrite(ctx, exec.StreamID{Port: exec.Port{URL: lis.Addr().String()}, PtransformID: "pt"})
	if err != nil {
		t.Fatal(err)
	}
	<-hs.entered
	lis.stall()

	flushDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 4e6)
		for {
			if _, err := w.Write(buf); err != nil {
				flushDone <- err
				return
			}
			if _, err := w.Write([]byte{1}); err != nil {
				flushDone <- err
				return
			}
		}
	}()
	select {
	case err := <-flushDone:
		t.Fatalf("flush returned before Close: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- s.Close() }()
	time.Sleep(200 * time.Millisecond)
	lis.fail()

	timeout := time.After(3 * time.Second)
	gotFlush, gotClose := false, false
	for !gotFlush || !gotClose {
		select {
		case <-flushDone:
			gotFlush = true
		case <-closeDone:
			gotClose = true
		case <-timeout:
			t.Fatal("recreate and closeInstruction deadlocked")
		}
	}
}

// After a stream fails, the next Open must dial a new channel.
// It must not return the channel whose stream is already dead.
func TestDataChannelOpen_skipsFailedChannel(t *testing.T) {
	hs := newHoldDataServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	fnpb.RegisterBeamFnDataServer(gs, hs)
	go gs.Serve(lis)
	defer gs.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &DataChannelManager{}
	port := exec.Port{URL: lis.Addr().String()}
	ch1, err := m.Open(ctx, port)
	if err != nil {
		t.Fatal(err)
	}
	<-hs.entered
	ch1.mu.Lock()
	ch1.terminateStreamOnError(io.EOF)
	ch1.mu.Unlock()

	ch2, err := m.Open(ctx, port)
	if err != nil {
		t.Fatal(err)
	}
	if ch2 == ch1 {
		t.Fatal("Open returned a failed channel")
	}
}

type holdDataServer struct {
	fnpb.UnimplementedBeamFnDataServer
	entered chan struct{}
	once    sync.Once
}

func newHoldDataServer() *holdDataServer {
	return &holdDataServer{entered: make(chan struct{})}
}

func (s *holdDataServer) Data(stream fnpb.BeamFnData_DataServer) error {
	s.once.Do(func() { close(s.entered) })
	<-stream.Context().Done()
	return stream.Context().Err()
}

type stallListener struct {
	net.Listener
	mu    sync.Mutex
	conns []*stallConn
}

func newStallListener(t *testing.T) *stallListener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return &stallListener{Listener: l}
}

func (l *stallListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(2048)
		_ = tc.SetWriteBuffer(2048)
	}
	sc := &stallConn{Conn: c, closed: make(chan struct{})}
	l.mu.Lock()
	l.conns = append(l.conns, sc)
	l.mu.Unlock()
	return sc, nil
}

func (l *stallListener) stall() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.stalled.Store(true)
	}
}

func (l *stallListener) fail() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.fail()
	}
}

type stallConn struct {
	net.Conn
	stalled atomic.Bool
	once    sync.Once
	closed  chan struct{}
}

func (c *stallConn) Read(p []byte) (int, error) {
	if c.stalled.Load() {
		<-c.closed
		return 0, io.EOF
	}
	return c.Conn.Read(p)
}

func (c *stallConn) fail() {
	c.stalled.Store(true)
	c.once.Do(func() {
		_ = c.Conn.Close()
		close(c.closed)
	})
}

type noopDataClient struct {
}

func (*noopDataClient) Recv() (*fnpb.Elements, error) {
	return nil, nil
}

func (*noopDataClient) Send(*fnpb.Elements) error {
	return nil
}

func BenchmarkDataWriter(b *testing.B) {
	fourB := []byte{42, 23, 78, 159}
	sixteenB := bytes.Repeat(fourB, 4)
	oneKiloB := bytes.Repeat(sixteenB, 64)
	oneMegaB := bytes.Repeat(oneKiloB, 1024)
	benches := []struct {
		name string
		data []byte
	}{
		{"4B", fourB},
		{"16B", sixteenB},
		{"1KB", oneKiloB},
		{"4KB", bytes.Repeat(oneKiloB, 4)},
		{"100KB", bytes.Repeat(oneKiloB, 100)},
		{"1MB", oneMegaB},
		{"10MB", bytes.Repeat(oneMegaB, 10)},
		{"100MB", bytes.Repeat(oneMegaB, 100)},
		{"256MB", bytes.Repeat(oneMegaB, 256)},
	}
	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			ndc := &noopDataClient{}
			dc := &DataChannel{
				id:      "dcid",
				client:  ndc,
				writers: map[instructionID]map[string]*dataWriter{},
			}
			w := dataWriter{
				ch: dc,
				id: clientID{
					ptransformID: "pid",
					instID:       instructionID("instID"),
				},
			}

			for i := 0; i < b.N; i++ {
				w.Write(bench.data)
			}
			w.Close()
		})
	}
}
