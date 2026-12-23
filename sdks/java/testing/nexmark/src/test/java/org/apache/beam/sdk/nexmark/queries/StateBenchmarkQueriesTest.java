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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.NexmarkOptions;
import org.apache.beam.sdk.nexmark.NexmarkQueryName;
import org.apache.beam.sdk.nexmark.NexmarkSuite;
import org.apache.beam.sdk.nexmark.NexmarkUtils;
import org.apache.beam.sdk.nexmark.model.BidsPerSession;
import org.apache.beam.sdk.nexmark.model.Event;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.UsesStatefulParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Smoke tests for streaming state-access benchmark Nexmark queries. */
@RunWith(JUnit4.class)
public class StateBenchmarkQueriesTest {

  @Rule public final transient TestPipeline p = TestPipeline.create();

  private static NexmarkConfiguration smallConfig() {
    NexmarkConfiguration cfg = NexmarkConfiguration.DEFAULT.copy();
    cfg.numEventGenerators = 1;
    cfg.numEvents = 200;
    cfg.windowSizeSec = 5;
    cfg.windowPeriodSec = 2;
    cfg.maxLogEvents = 16;
    return cfg;
  }

  @Test
  public void testExcludedFromDefaultSmokeSuite() {
    NexmarkOptions options = PipelineOptionsFactory.as(NexmarkOptions.class);
    for (NexmarkConfiguration cfg : NexmarkSuite.SMOKE.getConfigurations(options)) {
      Assert.assertNotEquals(NexmarkQueryName.NEW_KEY_WINDOWS, cfg.query);
      Assert.assertNotEquals(NexmarkQueryName.EARLY_LATE_ACCUMULATING, cfg.query);
      Assert.assertNotEquals(NexmarkQueryName.MIXED_STATE_SIZE, cfg.query);
    }
    Assert.assertEquals(NexmarkQueryName.NEW_KEY_WINDOWS, NexmarkQueryName.fromId("17"));
    Assert.assertEquals(NexmarkQueryName.EARLY_LATE_ACCUMULATING, NexmarkQueryName.fromId("18"));
    Assert.assertEquals(NexmarkQueryName.MIXED_STATE_SIZE, NexmarkQueryName.fromId("19"));
  }

  @Test
  @Category(NeedsRunner.class)
  @SuppressWarnings("unchecked")
  public void testNewKeyWindowsProducesOutput() {
    NexmarkConfiguration cfg = smallConfig();
    NexmarkUtils.setupPipeline(NexmarkUtils.CoderStrategy.HAND, p);
    PCollection<Event> events = p.apply(NexmarkUtils.batchEventsSource(cfg));
    PCollection<TimestampedValue<BidsPerSession>> out =
        (PCollection<TimestampedValue<BidsPerSession>>)
            events.apply(new NexmarkQuery<>(cfg, new NewKeyWindowsQuery(cfg)));
    PAssert.that(out)
        .satisfies(
            items -> {
              assertThat(items, is(not(emptyIterable())));
              return null;
            });
    p.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  @SuppressWarnings("unchecked")
  public void testEarlyLateAccumulatingProducesOutput() {
    NexmarkConfiguration cfg = smallConfig();
    NexmarkUtils.setupPipeline(NexmarkUtils.CoderStrategy.HAND, p);
    PCollection<Event> events = p.apply(NexmarkUtils.batchEventsSource(cfg));
    PCollection<TimestampedValue<BidsPerSession>> out =
        (PCollection<TimestampedValue<BidsPerSession>>)
            events.apply(new NexmarkQuery<>(cfg, new EarlyLateAccumulatingQuery(cfg)));
    PAssert.that(out)
        .satisfies(
            items -> {
              assertThat(items, is(not(emptyIterable())));
              return null;
            });
    p.run().waitUntilFinish();
  }

  @Test
  @Category({NeedsRunner.class, UsesStatefulParDo.class})
  @SuppressWarnings("unchecked")
  public void testMixedStateSizeProducesOutput() {
    NexmarkConfiguration cfg = smallConfig();
    NexmarkUtils.setupPipeline(NexmarkUtils.CoderStrategy.HAND, p);
    PCollection<Event> events = p.apply(NexmarkUtils.batchEventsSource(cfg));
    PCollection<TimestampedValue<BidsPerSession>> out =
        (PCollection<TimestampedValue<BidsPerSession>>)
            events.apply(new NexmarkQuery<>(cfg, new MixedStateSizeQuery(cfg)));
    PAssert.that(out)
        .satisfies(
            items -> {
              assertThat(items, is(not(emptyIterable())));
              return null;
            });
    p.run().waitUntilFinish();
  }
}
