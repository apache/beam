/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.nexmark.queries;

import java.util.Arrays;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.model.BidsPerSession;
import org.apache.beam.sdk.nexmark.model.Event;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/**
 * Streaming benchmark query exercising per-cell state cache budgets: each bidder key maintains two
 * tiny {@link ValueState} cells alongside a large {@link BagState} cell in the global namespace.
 */
@SuppressWarnings("nullness")
public class MixedStateSizeQuery extends NexmarkQueryTransform<BidsPerSession> {
  private static final int HISTORY_ENTRY_BYTES = 2048;
  private final NexmarkConfiguration configuration;

  public MixedStateSizeQuery(NexmarkConfiguration configuration) {
    super("MixedStateSizeQuery");
    this.configuration = configuration;
  }

  private static String buildPadding() {
    char[] chars = new char[HISTORY_ENTRY_BYTES];
    Arrays.fill(chars, 'x');
    return new String(chars);
  }

  private static class MixedStateDoFn extends DoFn<KV<Long, Long>, BidsPerSession> {
    private static final String PADDING = buildPadding();
    private final int flushEvery;

    @StateId("count")
    private final StateSpec<ValueState<Long>> countSpec = StateSpecs.value(VarLongCoder.of());

    @StateId("lastPrice")
    private final StateSpec<ValueState<Long>> lastPriceSpec = StateSpecs.value(VarLongCoder.of());

    @StateId("history")
    private final StateSpec<BagState<String>> historySpec = StateSpecs.bag(StringUtf8Coder.of());

    MixedStateDoFn(int flushEvery) {
      this.flushEvery = flushEvery;
    }

    @ProcessElement
    public void processElement(
        ProcessContext c,
        @StateId("count") ValueState<Long> countState,
        @StateId("lastPrice") ValueState<Long> lastPriceState,
        @StateId("history") BagState<String> historyState) {
      countState.readLater();
      lastPriceState.readLater();
      Long prevCount = countState.read();
      Long prevPrice = lastPriceState.read();
      long nextCount = (prevCount == null ? 0L : prevCount) + 1L;
      long price = c.element().getValue();
      long last = prevPrice == null ? price : prevPrice;
      countState.write(nextCount);
      lastPriceState.write(price);
      if (nextCount % flushEvery == 0L) {
        historyState.clear();
      } else {
        historyState.add(PADDING);
      }
      c.output(new BidsPerSession(c.element().getKey(), nextCount ^ (last & 0L)));
    }
  }

  @Override
  public PCollection<BidsPerSession> expand(PCollection<Event> events) {
    int flushEvery = Math.max(16, configuration.maxLogEvents);
    return events
        .apply(NexmarkQueryUtil.JUST_BIDS)
        .apply(
            name + ".ByBidder",
            ParDo.of(
                new DoFn<Bid, KV<Long, Long>>() {
                  @ProcessElement
                  public void processElement(ProcessContext c) {
                    Bid bid = c.element();
                    c.output(KV.of(bid.bidder, bid.price));
                  }
                }))
        .apply(Window.into(new GlobalWindows()))
        .apply(name + ".Stateful", ParDo.of(new MixedStateDoFn(flushEvery)));
  }
}
