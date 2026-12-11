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

package exec

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/mtime"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/typex"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/internal/errors"
)

// WindowInto places each element in one or more windows.
type WindowInto struct {
	UID UnitID
	Fn  *window.Fn
	Out Node

	invoker *window.WindowFnInvoker // non-nil for CustomWindows
}

// ID returns the UnitID for this unit.
func (w *WindowInto) ID() UnitID {
	return w.UID
}

func (w *WindowInto) Up(ctx context.Context) error {
	var err error
	w.invoker, err = invokerFor(w.Fn)
	return err
}

// invokerFor returns the invoker for a custom WindowFn, or nil for the
// built-in kinds. Callers cache the result rather than rebuilding it per
// element: construction costs a registry lookup and a closure allocation.
func invokerFor(wfn *window.Fn) (*window.WindowFnInvoker, error) {
	if wfn.Kind != window.CustomWindows {
		return nil, nil
	}
	return window.NewWindowFnInvoker(wfn.CustomFn)
}

func (w *WindowInto) StartBundle(ctx context.Context, id string, data DataContext) error {
	return w.Out.StartBundle(ctx, id, data)
}

func (w *WindowInto) ProcessElement(ctx context.Context, elm *FullValue, values ...ReStream) error {
	windowed := &FullValue{
		Windows:   assignWindows(w.Fn, w.invoker, elm.Timestamp, elm.Elm, elm.Elm2),
		Timestamp: elm.Timestamp,
		Elm:       elm.Elm,
		Elm2:      elm.Elm2,
		Pane:      elm.Pane,
	}
	return w.Out.ProcessElement(ctx, windowed, values...)
}

// assignWindows assigns windows for ts. inv is the cached invoker for
// CustomWindows and is unused for the built-in kinds.
func assignWindows(wfn *window.Fn, inv *window.WindowFnInvoker, ts typex.EventTime, elm, elm2 any) []typex.Window {
	switch wfn.Kind {
	case window.GlobalWindows:
		return window.SingleGlobalWindow

	case window.FixedWindows:
		start := ts - floorMod(ts, mtime.FromDuration(wfn.Size))
		end := mtime.Min(start.Add(wfn.Size), mtime.EndOfGlobalWindowTime.Add(time.Millisecond))
		return []typex.Window{window.IntervalWindow{Start: start, End: end}}

	case window.SlidingWindows:
		var ret []typex.Window

		period := mtime.FromDuration(wfn.Period)
		lastStart := ts - floorMod(ts, period)
		for start := lastStart; start > ts.Subtract(wfn.Size); start -= period {
			ret = append(ret, window.IntervalWindow{Start: start, End: start.Add(wfn.Size)})
		}
		return ret
	case window.Sessions:
		// Assign each element into a window from its timestamp until Gap in the
		// future.  Overlapping windows (representing elements within Gap of
		// each other) will be merged.
		return []typex.Window{window.IntervalWindow{Start: ts, End: ts.Add(wfn.Gap)}}

	case window.CustomWindows:
		return inv.Invoke(ts, elm, elm2)

	default:
		panic(fmt.Sprintf("Unexpected window fn: %v", wfn))
	}
}

// floorMod returns t modulo n in [0, n), also for a t before the epoch. Go's % operator rounds
// toward zero and gives a negative result there, which would start the window after t.
func floorMod(t, n mtime.Time) mtime.Time {
	m := t % n
	if m < 0 {
		m += n
	}
	return m
}

func (w *WindowInto) FinishBundle(ctx context.Context) error {
	return w.Out.FinishBundle(ctx)
}

func (w *WindowInto) Down(ctx context.Context) error {
	return nil
}

func (w *WindowInto) String() string {
	return fmt.Sprintf("WindowInto[%v]. Out:%v", w.Fn, w.Out.ID())
}

// MapWindows maps each element window from a main input window space
// to window from a side input window space.
type MapWindows struct {
	UID UnitID
	Fn  WindowMapper
	Out Node

	FnUrn string // Keep the urn for debugging purposes.
}

// ID returns the UnitID for this unit.
func (m *MapWindows) ID() UnitID {
	return m.UID
}

// Up does nothing
func (m *MapWindows) Up(_ context.Context) error {
	return nil
}

func (m *MapWindows) StartBundle(ctx context.Context, id string, data DataContext) error {
	return m.Out.StartBundle(ctx, id, data)
}

func (m *MapWindows) ProcessElement(ctx context.Context, elm *FullValue, values ...ReStream) error {
	// MapWindows ends up with the wrappedDecode path, which can pass the value window through the
	// Window field. Use that as the default for resilience to a change to match the coder correctly.
	win := elm.Windows[0]
	if elm.Elm2 != nil {
		w, ok := elm.Elm2.(typex.Window)
		if !ok {
			return errors.Errorf("not a Window Value, got %T", elm.Elm2)
		}
		win = w
	}
	newW, err := m.Fn.MapWindow(win)
	if err != nil {
		return err
	}
	out := &FullValue{
		Elm:       elm.Elm,
		Elm2:      newW,
		Timestamp: elm.Timestamp,
		Windows:   elm.Windows,
		Pane:      elm.Pane,
	}
	return m.Out.ProcessElement(ctx, out, values...)
}

// FinishBundle propagates finish bundle to downstream nodes.
func (m *MapWindows) FinishBundle(ctx context.Context) error {
	return m.Out.FinishBundle(ctx)
}

// Down does nothing.
func (m *MapWindows) Down(_ context.Context) error {
	return nil
}

func (m *MapWindows) String() string {
	return fmt.Sprintf("MapWindows[%v]. Out:%v", m.FnUrn, m.Out.ID())
}

// WindowMapper defines an interface maps windows from a main input window space
// to windows from a side input window space. Used during side input materialization.
type WindowMapper interface {
	MapWindow(w typex.Window) (typex.Window, error)
}

type windowMapper struct {
	wfn *window.Fn
	inv *window.WindowFnInvoker // non-nil for CustomWindows
}

func newWindowMapper(wfn *window.Fn) (*windowMapper, error) {
	inv, err := invokerFor(wfn)
	if err != nil {
		return nil, err
	}
	return &windowMapper{wfn: wfn, inv: inv}, nil
}

func (f *windowMapper) MapWindow(w typex.Window) (typex.Window, error) {
	candidates := assignWindows(f.wfn, f.inv, w.MaxTimestamp(), nil, nil)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("failed to map main input window to side input window with WindowFn %v", f.wfn.String())
	}
	// Picking the last candidate relies on sliding windows appending the
	// latest window first, which is an invariant of the built-in kinds only.
	// Java offers this maximum-timestamp mapping solely for
	// PartitioningWindowFn, which assigns to exactly one window, so require
	// that of custom WindowFns rather than picking one arbitrarily.
	if f.wfn.Kind == window.CustomWindows && len(candidates) != 1 {
		return nil, errors.Errorf("custom WindowFn %v assigned %v windows to the side input window for %v; side input mapping requires exactly one", f.wfn.String(), len(candidates), w)
	}
	// Return earliest candidate window in terms of event time (only relevant for sliding windows)
	// Sliding windows append the latest window first in assignWindows.
	return candidates[len(candidates)-1], nil
}
