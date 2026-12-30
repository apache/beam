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
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

/**
 * Streaming benchmark query with high {@code is_new_key} churn: keys bids by a monotonically
 * advancing {@code (windowBucket, auction)} identifier inside fixed windows so each key arrives
 * fresh, accumulates a small number of bids, fires once at end-of-window, and expires.
 */
public class NewKeyWindowsQuery extends NexmarkQueryTransform<BidsPerSession> {
  private static final long WINDOW_KEY_STRIDE = 100_000_003L;
  private final NexmarkConfiguration configuration;

  public NewKeyWindowsQuery(NexmarkConfiguration configuration) {
    super("NewKeyWindowsQuery");
    this.configuration = configuration;
  }

  @Override
  public PCollection<BidsPerSession> expand(PCollection<Event> events) {
    long windowSec = Math.max(1L, configuration.windowSizeSec);
    long windowMs = windowSec * 1000L;
    return events
        .apply(NexmarkQueryUtil.JUST_BIDS)
        .apply(
            name + ".RekeyPerWindowAuction",
            ParDo.of(
                new DoFn<Bid, Long>() {
                  @ProcessElement
                  public void processElement(ProcessContext c) {
                    Bid bid = c.element();
                    long bucket = bid.dateTime.getMillis() / windowMs;
                    c.output(bucket * WINDOW_KEY_STRIDE + bid.auction);
                  }
                }))
        .apply(Window.into(FixedWindows.of(Duration.standardSeconds(windowSec))))
        .apply(Count.perElement())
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
