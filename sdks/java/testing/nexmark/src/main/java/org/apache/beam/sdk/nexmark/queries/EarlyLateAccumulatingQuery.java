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

import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.model.BidsPerSession;
import org.apache.beam.sdk.nexmark.model.Event;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

/**
 * Streaming benchmark query exercising {@link AfterWatermark} with early processing-time firings,
 * late pane-count firings, allowed lateness, and accumulating mode with {@link
 * Window.ClosingBehavior#FIRE_ALWAYS}.
 */
public class EarlyLateAccumulatingQuery extends NexmarkQueryTransform<BidsPerSession> {
  private final NexmarkConfiguration configuration;

  public EarlyLateAccumulatingQuery(NexmarkConfiguration configuration) {
    super("EarlyLateAccumulatingQuery");
    this.configuration = configuration;
  }

  @Override
  public PCollection<BidsPerSession> expand(PCollection<Event> events) {
    long windowSec = Math.max(2L, configuration.windowSizeSec);
    long earlySec = Math.max(1L, configuration.windowPeriodSec);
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
        .apply(
            Window.<KV<Long, Long>>into(FixedWindows.of(Duration.standardSeconds(windowSec)))
                .triggering(
                    AfterWatermark.pastEndOfWindow()
                        .withEarlyFirings(
                            AfterProcessingTime.pastFirstElementInPane()
                                .plusDelayOf(Duration.standardSeconds(earlySec)))
                        .withLateFirings(AfterPane.elementCountAtLeast(2)))
                .accumulatingFiredPanes()
                .withAllowedLateness(
                    Duration.standardSeconds(windowSec), Window.ClosingBehavior.FIRE_ALWAYS))
        .apply(Sum.longsPerKey())
        .apply(
            name + ".ToResult",
            ParDo.of(
                new DoFn<KV<Long, Long>, BidsPerSession>() {
                  @ProcessElement
                  public void processElement(ProcessContext c) {
                    c.output(new BidsPerSession(c.element().getKey(), c.element().getValue()));
                  }
                }));
  }
}
