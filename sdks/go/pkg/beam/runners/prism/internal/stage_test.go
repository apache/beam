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

package internal_test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/register"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism/internal"
)

func init() {
	register.Function3x0(dofnGBKToKV)
}

// dofnGBKToKV sums the grouped values and re-emits them under the same key,
// so GroupByKeys can be chained.
func dofnGBKToKV(k string, vs func(*int64) bool, emit func(string, int64)) {
	var v, sum int64
	for vs(&v) {
		sum += v
	}
	emit(k, sum)
}

// TestRunnerTransform_DelayedProgressLoop is a regression test for a nil
// pointer panic when a runner transform's bundle goroutine is descheduled for
// longer than a progress tick before entering the progress loop.
//
// Runner transforms (e.g. GroupByKey) have no SDK worker, but their bundle
// response and data channels are closed immediately. If the progress ticker
// has also fired by the time the loop's select runs, select picks a ready case
// at random and previously could request progress from the nil worker.
//
// The hook makes the ticker always ready, so each runner bundle had a 2/3
// chance of panicking before the fix. Chaining many GroupByKeys makes a false
// pass vanishingly unlikely: (1/3)^numGBKs.
func TestRunnerTransform_DelayedProgressLoop(t *testing.T) {
	initRunner(t)

	restore := internal.SetTestHookBeforeProgressLoop(func(envID string) {
		if envID == "" { // Runner transform.
			time.Sleep(2 * internal.MinimumProgTick)
		}
	})
	t.Cleanup(restore)

	const numGBKs = 12
	p, s := beam.NewPipelineWithRoot()
	imp := beam.Impulse(s)
	col := beam.ParDo(s, dofnKV, imp)
	for i := 0; i < numGBKs; i++ {
		col = beam.ParDo(s, dofnGBKToKV, beam.GroupByKey(s, col))
	}
	sums := beam.ParDo(s, dofnGBK, beam.GroupByKey(s, col))
	beam.ParDo(s, &int64Check{Name: "delayed_progress", Want: []int{9, 12}}, sums)

	if _, err := executeWithT(context.Background(), t, p); err != nil {
		t.Fatal(err)
	}
}
