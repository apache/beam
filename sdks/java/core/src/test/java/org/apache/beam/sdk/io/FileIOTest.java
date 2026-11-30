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
package org.apache.beam.sdk.io;

import static org.apache.beam.sdk.io.fs.ResolveOptions.StandardResolveOptions.RESOLVE_FILE;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.MoreObjects.firstNonNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.isA;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Serializable;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.CopyOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.zip.GZIPOutputStream;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.io.fs.EmptyMatchTreatment;
import org.apache.beam.sdk.io.fs.MatchResult;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.BeamParallelJunit4Runner;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.UsesUnboundedPCollections;
import org.apache.beam.sdk.testing.UsesUnboundedSplittableParDo;
import org.apache.beam.sdk.transforms.Contextful;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Requirements;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.Watch;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollection.IsBounded;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Lists;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.ExpectedException;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;

/** Tests for {@link FileIO}. */
@RunWith(BeamParallelJunit4Runner.class)
public class FileIOTest implements Serializable {
  @Rule public transient TestPipeline p = TestPipeline.create();

  @Rule public transient TemporaryFolder tmpFolder = new TemporaryFolder();

  @Rule public transient ExpectedException thrown = ExpectedException.none();

  @Rule public transient Timeout globalTimeout = Timeout.seconds(1200);

  @Test
  @Category(NeedsRunner.class)
  public void testMatchAndMatchAll() throws IOException {
    Path firstPath = tmpFolder.newFile("first").toPath();
    Path secondPath = tmpFolder.newFile("second").toPath();
    int firstSize = 37;
    int secondSize = 42;
    long firstModified = 1541097000L;
    long secondModified = 1541098000L;
    Files.write(firstPath, new byte[firstSize]);
    Files.write(secondPath, new byte[secondSize]);
    Files.setLastModifiedTime(firstPath, FileTime.fromMillis(firstModified));
    Files.setLastModifiedTime(secondPath, FileTime.fromMillis(secondModified));
    MatchResult.Metadata firstMetadata = metadata(firstPath, firstSize, firstModified);
    MatchResult.Metadata secondMetadata = metadata(secondPath, secondSize, secondModified);

    PAssert.that(
            p.apply(
                "Match existing",
                FileIO.match().filepattern(tmpFolder.getRoot().getAbsolutePath() + "/*")))
        .containsInAnyOrder(firstMetadata, secondMetadata);
    PAssert.that(
            p.apply(
                "Match existing with provider",
                FileIO.match()
                    .filepattern(p.newProvider(tmpFolder.getRoot().getAbsolutePath() + "/*"))))
        .containsInAnyOrder(firstMetadata, secondMetadata);
    PAssert.that(
            p.apply("Create existing", Create.of(tmpFolder.getRoot().getAbsolutePath() + "/*"))
                .apply("MatchAll existing", FileIO.matchAll()))
        .containsInAnyOrder(firstMetadata, secondMetadata);

    PAssert.that(
            p.apply(
                "Match non-existing ALLOW",
                FileIO.match()
                    .filepattern(tmpFolder.getRoot().getAbsolutePath() + "/blah")
                    .withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW)))
        .empty();
    PAssert.that(
            p.apply(
                    "Create non-existing",
                    Create.of(tmpFolder.getRoot().getAbsolutePath() + "/blah"))
                .apply(
                    "MatchAll non-existing ALLOW",
                    FileIO.matchAll().withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW)))
        .empty();

    PAssert.that(
            p.apply(
                "Match non-existing ALLOW_IF_WILDCARD",
                FileIO.match()
                    .filepattern(tmpFolder.getRoot().getAbsolutePath() + "/blah*")
                    .withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW_IF_WILDCARD)))
        .empty();
    PAssert.that(
            p.apply(
                    "Create non-existing wildcard + explicit",
                    Create.of(tmpFolder.getRoot().getAbsolutePath() + "/blah*"))
                .apply(
                    "MatchAll non-existing ALLOW_IF_WILDCARD",
                    FileIO.matchAll()
                        .withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW_IF_WILDCARD)))
        .empty();
    PAssert.that(
            p.apply(
                    "Create non-existing wildcard + default",
                    Create.of(tmpFolder.getRoot().getAbsolutePath() + "/blah*"))
                .apply("MatchAll non-existing default", FileIO.matchAll()))
        .empty();

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMatchDisallowEmptyDefault() throws IOException {
    p.apply("Match", FileIO.match().filepattern(tmpFolder.getRoot().getAbsolutePath() + "/*"));

    thrown.expectCause(isA(FileNotFoundException.class));
    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMatchDisallowEmptyExplicit() throws IOException {
    p.apply(
        FileIO.match()
            .filepattern(tmpFolder.getRoot().getAbsolutePath() + "/*")
            .withEmptyMatchTreatment(EmptyMatchTreatment.DISALLOW));

    thrown.expectCause(isA(FileNotFoundException.class));
    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMatchDisallowEmptyNonWildcard() throws IOException {
    p.apply(
        FileIO.match()
            .filepattern(tmpFolder.getRoot().getAbsolutePath() + "/blah")
            .withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW_IF_WILDCARD));

    thrown.expectCause(isA(FileNotFoundException.class));
    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMatchAllDisallowEmptyExplicit() throws IOException {
    p.apply(Create.of(tmpFolder.getRoot().getAbsolutePath() + "/*"))
        .apply(FileIO.matchAll().withEmptyMatchTreatment(EmptyMatchTreatment.DISALLOW));
    thrown.expectCause(isA(FileNotFoundException.class));
    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMatchAllDisallowEmptyNonWildcard() throws IOException {
    p.apply(Create.of(tmpFolder.getRoot().getAbsolutePath() + "/blah"))
        .apply(FileIO.matchAll().withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW_IF_WILDCARD));
    thrown.expectCause(isA(FileNotFoundException.class));
    p.run();
  }

  /** DoFn that copy test files from source to watch path. */
  private static class CopyFilesFn
      extends DoFn<KV<String, MatchResult.Metadata>, MatchResult.Metadata> {
    public CopyFilesFn(Path sourcePath, Path watchPath, long baseTimestampMillis) {
      this.sourcePathStr = sourcePath.toString();
      this.watchPathStr = watchPath.toString();
      this.baseTimestampMillis = baseTimestampMillis;
    }

    @StateId("count")
    @SuppressWarnings("unused")
    private final StateSpec<ValueState<Integer>> countSpec = StateSpecs.value(VarIntCoder.of());

    @ProcessElement
    public void processElement(ProcessContext context, @StateId("count") ValueState<Integer> count)
        throws IOException, InterruptedException {
      int current = firstNonNull(count.read(), 0);
      // unpack value as output
      context.output(Objects.requireNonNull(context.element()).getValue());

      CopyOption[] cpOptions = {StandardCopyOption.COPY_ATTRIBUTES};
      CopyOption[] updOptions = {
        StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES
      };
      final Path sourcePath = Paths.get(sourcePathStr);
      final Path watchPath = Paths.get(watchPathStr);

      if (0 == current) {
        Thread.sleep(100);
        // Ensure overwrite updates get a distinct mtime even when COPY_ATTRIBUTES is enabled.
        Files.setLastModifiedTime(
            sourcePath.resolve("first"), FileTime.fromMillis(baseTimestampMillis + 2000));
        Files.copy(sourcePath.resolve("first"), watchPath.resolve("first"), updOptions);
        Files.copy(sourcePath.resolve("second"), watchPath.resolve("second"), cpOptions);
      } else if (1 == current) {
        Thread.sleep(100);
        FileTime updateTime = FileTime.fromMillis(baseTimestampMillis + 4000);
        Files.setLastModifiedTime(sourcePath.resolve("first"), updateTime);
        Files.setLastModifiedTime(sourcePath.resolve("second"), updateTime);
        Files.copy(sourcePath.resolve("first"), watchPath.resolve("first"), updOptions);
        Files.copy(sourcePath.resolve("second"), watchPath.resolve("second"), updOptions);
        Files.copy(sourcePath.resolve("third"), watchPath.resolve("third"), cpOptions);
      }
      count.write(current + 1);
    }

    // Member variables need to be serializable.
    private final String sourcePathStr;
    private final String watchPathStr;
    private final long baseTimestampMillis;
  }

  private static class AfterNumberOfNewOutputs
      implements Watch.Growth.TerminationCondition<String, Integer> {
    private final int numOutputs;

    public AfterNumberOfNewOutputs(int numOutputs) {
      this.numOutputs = numOutputs;
    }

    @Override
    public org.apache.beam.sdk.coders.Coder<Integer> getStateCoder() {
      return VarIntCoder.of();
    }

    @Override
    public Integer forNewInput(org.joda.time.Instant now, String input) {
      return 0;
    }

    @Override
    public Integer onSeenNewOutput(org.joda.time.Instant now, Integer state) {
      return (state == null ? 0 : state) + 1;
    }

    @Override
    public boolean canStopPolling(org.joda.time.Instant now, Integer state) {
      return (state == null ? 0 : state) >= numOutputs;
    }

    @Override
    public String toString(Integer state) {
      return "AfterNumberOfNewOutputs(" + state + "/" + numOutputs + ")";
    }
  }

  @Test
  @Category({NeedsRunner.class, UsesUnboundedSplittableParDo.class})
  public void testMatchWatchForNewFiles() throws IOException, InterruptedException {
    final int numFiles = 3;
    final int numFirstFiles = 3;
    final int numUpdatedFiles = 6; // first x3, second x2, third x1

    // Write some files to a "source" directory.
    final Path sourcePath = tmpFolder.getRoot().toPath().resolve("source");
    sourcePath.toFile().mkdir();
    Files.write(sourcePath.resolve("first"), new byte[42]);
    Files.write(sourcePath.resolve("second"), new byte[37]);
    Files.write(sourcePath.resolve("third"), new byte[99]);
    // Keep controlled mtimes in the past so updates are distinct without future timestamps.
    long baseTimestampMillis = System.currentTimeMillis() - Duration.standardMinutes(1).getMillis();
    FileTime baseTimestamp = FileTime.fromMillis(baseTimestampMillis);
    Files.setLastModifiedTime(sourcePath.resolve("first"), baseTimestamp);
    Files.setLastModifiedTime(sourcePath.resolve("second"), baseTimestamp);
    Files.setLastModifiedTime(sourcePath.resolve("third"), baseTimestamp);

    // Create a "watch" directory that the pipeline will copy files into.
    final Path watchPath = tmpFolder.getRoot().toPath().resolve("watch");
    watchPath.toFile().mkdir();
    PCollection<MatchResult.Metadata> matchMetadata =
        p.apply(
            "match filename through match",
            FileIO.match()
                .filepattern(watchPath.resolve("*").toString())
                .continuously(
                    Duration.millis(100),
                    Watch.Growth.eitherOf(
                        new AfterNumberOfNewOutputs(numFiles),
                        Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10)))));
    PCollection<MatchResult.Metadata> matchAllMetadata =
        p.apply("create for matchAll new files", Create.of(watchPath.resolve("*").toString()))
            .apply(
                "match filename through matchAll",
                FileIO.matchAll()
                    .continuously(
                        Duration.millis(100),
                        Watch.Growth.eitherOf(
                            new AfterNumberOfNewOutputs(numFiles),
                            Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10)))));
    PCollection<MatchResult.Metadata> matchUpdatedMetadata =
        p.apply(
            "match updated",
            FileIO.match()
                .filepattern(watchPath.resolve("first").toString())
                .continuously(
                    Duration.millis(100),
                    Watch.Growth.eitherOf(
                        new AfterNumberOfNewOutputs(numFirstFiles),
                        Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10))),
                    true));
    PCollection<MatchResult.Metadata> matchAllUpdatedMetadata =
        p.apply("create for matchAll updated files", Create.of(watchPath.resolve("*").toString()))
            .apply(
                "matchAll updated",
                FileIO.matchAll()
                    .continuously(
                        Duration.millis(100),
                        Watch.Growth.eitherOf(
                            new AfterNumberOfNewOutputs(numUpdatedFiles),
                            Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10))),
                        true));

    // write one file at the beginning. This will trigger the first output for matchAll
    Files.copy(
        sourcePath.resolve("first"),
        watchPath.resolve("first"),
        new StandardCopyOption[] {StandardCopyOption.COPY_ATTRIBUTES});

    // using matchMetadata outputs to trigger file copy on-the-fly
    matchMetadata =
        matchMetadata
            .apply(
                MapElements.into(
                        TypeDescriptors.kvs(
                            TypeDescriptors.strings(),
                            TypeDescriptor.of(MatchResult.Metadata.class)))
                    .via((metadata) -> KV.of("dumb key", metadata)))
            .apply(ParDo.of(new CopyFilesFn(sourcePath, watchPath, baseTimestampMillis)));

    assertEquals(PCollection.IsBounded.UNBOUNDED, matchMetadata.isBounded());
    assertEquals(PCollection.IsBounded.UNBOUNDED, matchAllMetadata.isBounded());
    assertEquals(PCollection.IsBounded.UNBOUNDED, matchUpdatedMetadata.isBounded());
    assertEquals(PCollection.IsBounded.UNBOUNDED, matchAllUpdatedMetadata.isBounded());

    // We fetch lastModifiedTime from the files in the "source" directory to avoid a race condition
    // with the writer thread.
    List<MatchResult.Metadata> expectedMatchNew =
        Arrays.asList(
            metadata(
                watchPath.resolve("first"), 42, lastModifiedMillis(sourcePath.resolve("first"))),
            metadata(
                watchPath.resolve("second"), 37, lastModifiedMillis(sourcePath.resolve("second"))),
            metadata(
                watchPath.resolve("third"), 99, lastModifiedMillis(sourcePath.resolve("third"))));
    PAssert.that(matchMetadata).containsInAnyOrder(expectedMatchNew);
    PAssert.that(matchAllMetadata).containsInAnyOrder(expectedMatchNew);

    List<String> expectedMatchUpdated = Arrays.asList("first", "first", "first");
    PCollection<String> matchUpdatedCount =
        matchUpdatedMetadata.apply(
            "pick up match file name",
            MapElements.into(TypeDescriptors.strings())
                .via((metadata) -> metadata.resourceId().getFilename()));
    PAssert.that(matchUpdatedCount).containsInAnyOrder(expectedMatchUpdated);

    // Check watch for file updates. Compare only filename since modified time of copied files are
    // uncontrolled.
    List<String> expectedMatchAllUpdated =
        Arrays.asList("first", "first", "first", "second", "second", "third");
    PCollection<String> matchAllUpdatedCount =
        matchAllUpdatedMetadata.apply(
            "pick up matchAll file names",
            MapElements.into(TypeDescriptors.strings())
                .via((metadata) -> metadata.resourceId().getFilename()));
    PAssert.that(matchAllUpdatedCount).containsInAnyOrder(expectedMatchAllUpdated);

    p.run();
  }

  private static Path writeFileWithMtime(Path path, long mtimeMillis) throws IOException {
    Files.write(path, new byte[] {1});
    Files.setLastModifiedTime(path, FileTime.fromMillis(mtimeMillis));
    return path;
  }

  @Test
  public void testMatchPollFnTimestampCursorWatermark() throws Exception {
    Path dir = tmpFolder.newFolder("poll_watermark").toPath();
    String pattern = dir.toAbsolutePath() + File.separator + "*";
    Duration idleDelta = Duration.standardSeconds(10);

    FileIO.MatchAll.MatchPollFn pollFn = new FileIO.MatchAll.MatchPollFn(Duration.ZERO, idleDelta);
    // Empty match advances watermark to poll time minus idleWatermarkDelta.
    KV<List<TimestampedValue<MatchResult.Metadata>>, Instant> empty =
        pollFn.poll(pattern, new Instant(4000000L));
    assertTrue(empty.getKey().isEmpty());
    assertEquals(new Instant(4000000L).minus(idleDelta), empty.getValue());

    // Newer match advances watermark to newest mtime minus allowedLateness (not delayed by
    // idleWatermarkDelta) and timestamps outputs by mtime.
    writeFileWithMtime(dir.resolve("a"), 1234000L);
    writeFileWithMtime(dir.resolve("b"), 2345000L);
    KV<List<TimestampedValue<MatchResult.Metadata>>, Instant> first =
        pollFn.poll(pattern, new Instant(5000000L));
    assertEquals(new Instant(2345000L), first.getValue());
    Map<String, Instant> timestampsByFile = new HashMap<>();
    for (TimestampedValue<MatchResult.Metadata> tv : first.getKey()) {
      timestampsByFile.put(tv.getValue().resourceId().getFilename(), tv.getTimestamp());
    }
    assertEquals(new Instant(1234000L), timestampsByFile.get("a"));
    assertEquals(new Instant(2345000L), timestampsByFile.get("b"));

    // Quiet poll releases watermark to poll time minus idleWatermarkDelta; a newer match holds at
    // newest mtime; future mtime is capped at poll time.
    assertEquals(
        new Instant(6000000L).minus(idleDelta),
        pollFn.poll(pattern, new Instant(6000000L)).getValue());
    writeFileWithMtime(dir.resolve("c"), 3456000L);
    assertEquals(new Instant(3456000L), pollFn.poll(pattern, new Instant(7000000L)).getValue());
    writeFileWithMtime(dir.resolve("future"), 9000000L);
    assertEquals(new Instant(8000000L), pollFn.poll(pattern, new Instant(8000000L)).getValue());

    // Allowed lateness shifts both active and quiet watermarks back, survives serialization, and
    // saturates at min timestamp.
    Duration lateness = Duration.standardSeconds(30);
    FileIO.MatchAll.MatchPollFn latenessPollFn =
        SerializableUtils.clone(new FileIO.MatchAll.MatchPollFn(lateness, lateness));
    assertEquals(
        new Instant(5000000L).minus(lateness),
        latenessPollFn.poll(pattern, new Instant(5000000L)).getValue());
    assertEquals(
        new Instant(6000000L).minus(lateness),
        latenessPollFn.poll(pattern, new Instant(6000000L)).getValue());
    FileIO.MatchAll.MatchPollFn hugeLatenessPollFn =
        new FileIO.MatchAll.MatchPollFn(
            Duration.millis(Long.MAX_VALUE), Duration.millis(Long.MAX_VALUE));
    assertEquals(
        BoundedWindow.TIMESTAMP_MIN_VALUE,
        hugeLatenessPollFn.poll(pattern, new Instant(5000000L)).getValue());
  }

  private static class StageTimestampCursorFilesFn
      extends DoFn<MatchResult.Metadata, KV<String, Long>> {
    private final String stagingDir;
    private final String watchDir;
    private final long baseMillis;
    private final boolean testAllowedLateness;

    StageTimestampCursorFilesFn(
        Path stagingDir, Path watchDir, long baseMillis, boolean testAllowedLateness) {
      this.stagingDir = stagingDir.toString();
      this.watchDir = watchDir.toString();
      this.baseMillis = baseMillis;
      this.testAllowedLateness = testAllowedLateness;
    }

    @ProcessElement
    public void processElement(ProcessContext c) throws IOException {
      MatchResult.Metadata metadata = c.element();
      assertEquals(metadata.lastModifiedMillis(), c.timestamp().getMillis());
      String filename = metadata.resourceId().getFilename();
      Path staging = Paths.get(stagingDir);
      Path watch = Paths.get(watchDir);

      if (testAllowedLateness) {
        if ("first".equals(filename)) {
          moveIfExists(staging.resolve("too_old"), watch.resolve("too_old"));
          moveIfExists(staging.resolve("within_lateness"), watch.resolve("within_lateness"));
        }
      } else if ("first".equals(filename) && metadata.lastModifiedMillis() == baseMillis) {
        moveIfExists(staging.resolve("backdated"), watch.resolve("backdated"));
        moveIfExists(staging.resolve("twin"), watch.resolve("twin"));
      } else if ("twin".equals(filename)) {
        moveIfExists(staging.resolve("first_updated"), watch.resolve("first"));
        moveIfExists(staging.resolve("newer"), watch.resolve("newer"));
      }
      c.output(KV.of(filename, c.timestamp().getMillis()));
    }

    private static void moveIfExists(Path src, Path dst) throws IOException {
      if (Files.exists(src)) {
        Files.move(src, dst, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      }
    }
  }

  @Test
  @Category({NeedsRunner.class, UsesUnboundedSplittableParDo.class})
  public void testMatchContinuouslyWithTimestampCursor() throws IOException {
    long baseMillis =
        ((System.currentTimeMillis() - Duration.standardMinutes(1).getMillis()) / 1000) * 1000;

    Path stagingDir = tmpFolder.newFolder("cursor_staging").toPath();
    Path watchDir = tmpFolder.newFolder("cursor_watch").toPath();
    writeFileWithMtime(watchDir.resolve("initial_old"), baseMillis - 60_000L);
    writeFileWithMtime(watchDir.resolve("first"), baseMillis);
    writeFileWithMtime(stagingDir.resolve("backdated"), baseMillis - 10_000L);
    writeFileWithMtime(stagingDir.resolve("twin"), baseMillis);
    writeFileWithMtime(stagingDir.resolve("first_updated"), baseMillis + 5_000L);
    writeFileWithMtime(stagingDir.resolve("newer"), baseMillis + 10_000L);

    Path latenessStaging = tmpFolder.newFolder("lateness_staging").toPath();
    Path latenessWatch = tmpFolder.newFolder("lateness_watch").toPath();
    writeFileWithMtime(latenessWatch.resolve("first"), baseMillis);
    writeFileWithMtime(latenessStaging.resolve("too_old"), baseMillis - 20_000L);
    writeFileWithMtime(latenessStaging.resolve("within_lateness"), baseMillis - 5_000L);

    PCollection<MatchResult.Metadata> matches =
        p.apply(
            "match with timestamp cursor",
            FileIO.match()
                .filepattern(watchDir.toAbsolutePath() + File.separator + "*")
                .continuously(
                    Duration.millis(100),
                    Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10)))
                .withTimestampCursor());
    PCollection<MatchResult.Metadata> matchAllLateness =
        p.apply("create pattern", Create.of(latenessWatch.toAbsolutePath() + File.separator + "*"))
            .apply(
                "matchAll with timestamp cursor allowed lateness",
                FileIO.matchAll()
                    .continuously(
                        Duration.millis(100),
                        Watch.Growth.afterTimeSinceNewOutput(Duration.standardSeconds(10)))
                    .withTimestampCursor(Duration.standardSeconds(10)));
    assertEquals(PCollection.IsBounded.UNBOUNDED, matches.isBounded());
    assertEquals(PCollection.IsBounded.UNBOUNDED, matchAllLateness.isBounded());

    PAssert.that(
            matches.apply(
                "stage cursor files",
                ParDo.of(new StageTimestampCursorFilesFn(stagingDir, watchDir, baseMillis, false))))
        .containsInAnyOrder(
            KV.of("initial_old", baseMillis - 60_000L),
            KV.of("first", baseMillis),
            KV.of("twin", baseMillis),
            KV.of("first", baseMillis + 5_000L),
            KV.of("newer", baseMillis + 10_000L));

    PAssert.that(
            matchAllLateness.apply(
                "stage lateness files",
                ParDo.of(
                    new StageTimestampCursorFilesFn(
                        latenessStaging, latenessWatch, baseMillis, true))))
        .containsInAnyOrder(
            KV.of("first", baseMillis), KV.of("within_lateness", baseMillis - 5_000L));

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testRead() throws IOException {
    final String path = tmpFolder.newFile("file").getAbsolutePath();
    final String pathGZ = tmpFolder.newFile("file.gz").getAbsolutePath();
    Files.write(new File(path).toPath(), "Hello world".getBytes(StandardCharsets.UTF_8));
    try (Writer writer =
        new OutputStreamWriter(
            new GZIPOutputStream(new FileOutputStream(pathGZ)), StandardCharsets.UTF_8)) {
      writer.write("Hello world");
    }

    PCollection<MatchResult.Metadata> matches = p.apply("Match", FileIO.match().filepattern(path));
    PCollection<FileIO.ReadableFile> decompressedAuto =
        matches.apply("Read AUTO", FileIO.readMatches().withCompression(Compression.AUTO));
    PCollection<FileIO.ReadableFile> decompressedDefault =
        matches.apply("Read default", FileIO.readMatches());
    PCollection<FileIO.ReadableFile> decompressedUncompressed =
        matches.apply(
            "Read UNCOMPRESSED", FileIO.readMatches().withCompression(Compression.UNCOMPRESSED));
    for (PCollection<FileIO.ReadableFile> c :
        Arrays.asList(decompressedAuto, decompressedDefault, decompressedUncompressed)) {
      PAssert.thatSingleton(c)
          .satisfies(
              input -> {
                assertEquals(path, input.getMetadata().resourceId().toString());
                assertEquals("Hello world".length(), input.getMetadata().sizeBytes());
                assertEquals(Compression.UNCOMPRESSED, input.getCompression());
                assertTrue(input.getMetadata().isReadSeekEfficient());
                try {
                  assertEquals("Hello world", input.readFullyAsUTF8String());
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
                return null;
              });
    }

    PCollection<MatchResult.Metadata> matchesGZ =
        p.apply("Match GZ", FileIO.match().filepattern(pathGZ));
    PCollection<FileIO.ReadableFile> compressionAuto =
        matchesGZ.apply("Read GZ AUTO", FileIO.readMatches().withCompression(Compression.AUTO));
    PCollection<FileIO.ReadableFile> compressionDefault =
        matchesGZ.apply("Read GZ default", FileIO.readMatches());
    PCollection<FileIO.ReadableFile> compressionGzip =
        matchesGZ.apply("Read GZ GZIP", FileIO.readMatches().withCompression(Compression.GZIP));
    for (PCollection<FileIO.ReadableFile> c :
        Arrays.asList(compressionAuto, compressionDefault, compressionGzip)) {
      PAssert.thatSingleton(c)
          .satisfies(
              input -> {
                assertEquals(pathGZ, input.getMetadata().resourceId().toString());
                assertFalse(input.getMetadata().sizeBytes() == "Hello world".length());
                assertEquals(Compression.GZIP, input.getCompression());
                assertFalse(input.getMetadata().isReadSeekEfficient());
                try {
                  assertEquals("Hello world", input.readFullyAsUTF8String());
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
                return null;
              });
    }

    p.run();
  }

  private static MatchResult.Metadata metadata(Path path, int size, long lastModifiedMillis) {
    return MatchResult.Metadata.builder()
        .setResourceId(FileSystems.matchNewResource(path.toString(), false /* isDirectory */))
        .setIsReadSeekEfficient(true)
        .setSizeBytes(size)
        .setLastModifiedMillis(lastModifiedMillis)
        .build();
  }

  private static long lastModifiedMillis(Path path) throws IOException {
    return Files.getLastModifiedTime(path).toMillis();
  }

  private static FileIO.Write.FileNaming resolveFileNaming(FileIO.Write<?, ?> write)
      throws Exception {
    return write.resolveFileNamingFn().getClosure().apply(null, null);
  }

  private static String getDefaultFileName(FileIO.Write<?, ?> write) throws Exception {
    return resolveFileNaming(write).getFilename(null, null, 0, 0, null);
  }

  @Test
  public void testFilenameFnResolution() throws Exception {
    FileIO.Write.FileNaming foo = (window, paneInfo, numShards, shardIndex, compression) -> "foo";

    String expected =
        FileSystems.matchNewResource("test", true).resolve("foo", RESOLVE_FILE).toString();
    assertEquals(
        "Filenames should be resolved within a relative directory if '.to' is invoked",
        expected,
        getDefaultFileName(FileIO.writeDynamic().to("test").withNaming(o -> foo)));
    assertEquals(
        "Filenames should be resolved within a relative directory if '.to' is invoked",
        expected,
        getDefaultFileName(FileIO.write().to("test").withNaming(foo)));

    assertEquals(
        "Filenames should be resolved as the direct result of the filenaming function if '.to' "
            + "is not invoked",
        "foo",
        getDefaultFileName(FileIO.writeDynamic().withNaming(o -> foo)));
    assertEquals(
        "Filenames should be resolved as the direct result of the filenaming function if '.to' "
            + "is not invoked",
        "foo",
        getDefaultFileName(FileIO.write().withNaming(foo)));

    assertEquals(
        "Default to the defaultNaming if a filenaming isn't provided for a non-dynamic write",
        "output-00000-of-00000",
        resolveFileNaming(FileIO.write())
            .getFilename(
                GlobalWindow.INSTANCE,
                PaneInfo.ON_TIME_AND_ONLY_FIRING,
                0,
                0,
                Compression.UNCOMPRESSED));

    assertEquals(
        "Default Naming should take prefix and suffix into account if provided",
        "foo-00000-of-00000.bar",
        resolveFileNaming(FileIO.write().withPrefix("foo").withSuffix(".bar"))
            .getFilename(
                GlobalWindow.INSTANCE,
                PaneInfo.ON_TIME_AND_ONLY_FIRING,
                0,
                0,
                Compression.UNCOMPRESSED));

    assertEquals(
        "Filenames should be resolved within a relative directory if '.to' is invoked, "
            + "even with default naming",
        FileSystems.matchNewResource("test", true)
            .resolve("output-00000-of-00000", RESOLVE_FILE)
            .toString(),
        resolveFileNaming(FileIO.write().to("test"))
            .getFilename(
                GlobalWindow.INSTANCE,
                PaneInfo.ON_TIME_AND_ONLY_FIRING,
                0,
                0,
                Compression.UNCOMPRESSED));
  }

  @Test
  @Category(NeedsRunner.class)
  public void testFileIoDynamicNaming() throws IOException {
    // Test for BEAM-6407.

    String outputFileName = tmpFolder.newFile().getAbsolutePath();
    PCollectionView<String> outputFileNameView =
        p.apply("outputFileName", Create.of(outputFileName)).apply(View.asSingleton());

    Contextful.Fn<String, FileIO.Write.FileNaming> fileNaming =
        (element, c) ->
            (window, paneInfo, numShards, shardIndex, compression) ->
                c.sideInput(outputFileNameView) + "-" + shardIndex;

    p.apply(Create.of(""))
        .apply(
            "WriteDynamicFilename",
            FileIO.<String, String>writeDynamic()
                .by(SerializableFunctions.constant(""))
                .withDestinationCoder(StringUtf8Coder.of())
                .via(TextIO.sink())
                .withTempDirectory(tmpFolder.newFolder().getAbsolutePath())
                .withNaming(
                    Contextful.of(
                        fileNaming, Requirements.requiresSideInputs(outputFileNameView))));

    // We need to run the TestPipeline with the default options.
    p.run(PipelineOptionsFactory.create()).waitUntilFinish();
    assertTrue(
        "Output file shard 0 exists after pipeline completes",
        new File(outputFileName + "-0").exists());
  }

  @Test
  @Category({NeedsRunner.class, UsesUnboundedPCollections.class})
  public void testWriteUnboundedWithCustomBatchSize() throws IOException {
    File root = tmpFolder.getRoot();
    List<String> inputs = Arrays.asList("one", "two", "three", "four", "five", "six");

    PTransform<PCollection<String>, PCollection<String>> transform =
        Window.<String>into(FixedWindows.of(Duration.standardSeconds(10)))
            .triggering(AfterWatermark.pastEndOfWindow())
            .withAllowedLateness(Duration.ZERO)
            .discardingFiredPanes();

    FileIO.Write<Void, String> write =
        FileIO.<String>write()
            .via(TextIO.sink())
            .to(root.getAbsolutePath())
            .withPrefix("output")
            .withSuffix(".txt")
            .withAutoSharding()
            .withBatchSize(3)
            .withBatchSizeBytes(1024 * 1024) // Set high to avoid triggering flushing by byte count.
            .withBatchMaxBufferingDuration(
                Duration.standardMinutes(1)); // Set high to avoid triggering flushing by duration.

    // Prepare timestamps for the elements.
    List<Long> timestamps = new ArrayList<>();
    for (long i = 0; i < inputs.size(); i++) {
      timestamps.add(i + 1);
    }

    p.apply(Create.timestamped(inputs, timestamps).withCoder(StringUtf8Coder.of()))
        .setIsBoundedInternal(IsBounded.UNBOUNDED)
        .apply(transform)
        .apply(write);
    p.run().waitUntilFinish();

    // Verify that the custom batch parameters are set.
    assertEquals(3, write.getBatchSize().intValue());
    assertEquals(1024 * 1024, write.getBatchSizeBytes().intValue());
    assertEquals(Duration.standardMinutes(1), write.getBatchMaxBufferingDuration());

    // Verify file contents.
    checkFileContents(root, "output", inputs);

    // With auto-sharding, we can't assert on the exact number of output files, but because
    // batch size is 3 and there are 6 elements, we expect at least 2 files.
    final String pattern = new File(root, "output").getAbsolutePath() + "*";
    List<Metadata> metadata =
        FileSystems.match(Collections.singletonList(pattern)).get(0).metadata();
    assertTrue(metadata.size() >= 2);
  }

  @Test
  @Category({NeedsRunner.class, UsesUnboundedPCollections.class})
  public void testWriteUnboundedWithCustomBatchSizeBytes() throws IOException {
    File root = tmpFolder.getRoot();
    // The elements plus newline characters give a total of 4+4+6+5+5+4=28 bytes.
    List<String> inputs = Arrays.asList("one", "two", "three", "four", "five", "six");
    // Assign timestamps so that all elements fall into the same 10s window.
    List<Long> timestamps = Arrays.asList(1L, 2L, 3L, 4L, 5L, 6L);

    FileIO.Write<Void, String> write =
        FileIO.<String>write()
            .via(TextIO.sink())
            .to(root.getAbsolutePath())
            .withPrefix("output")
            .withSuffix(".txt")
            .withAutoSharding()
            .withBatchSize(1000) // Set high to avoid flushing by record count.
            .withBatchSizeBytes(10)
            .withBatchMaxBufferingDuration(
                Duration.standardMinutes(1)); // Set high to avoid flushing by duration.

    p.apply(Create.timestamped(inputs, timestamps).withCoder(StringUtf8Coder.of()))
        .setIsBoundedInternal(IsBounded.UNBOUNDED)
        .apply(
            Window.<String>into(FixedWindows.of(Duration.standardSeconds(10)))
                .triggering(AfterWatermark.pastEndOfWindow())
                .withAllowedLateness(Duration.ZERO)
                .discardingFiredPanes())
        .apply(write);

    p.run().waitUntilFinish();

    // Verify that the custom batch parameters are set.
    assertEquals(1000, write.getBatchSize().intValue());
    assertEquals(10, write.getBatchSizeBytes().intValue());
    assertEquals(Duration.standardMinutes(1), write.getBatchMaxBufferingDuration());
    checkFileContents(root, "output", inputs);

    // With auto-sharding, we cannot assert on the exact number of output files. The BatchSizeBytes
    // acts as a threshold for flushing; once buffer size reaches 10 bytes, a flush is triggered,
    // but more items may be added before it completes. With 28 bytes total, we can only guarantee
    // at least 2 files are produced.
    final String pattern = new File(root, "output").getAbsolutePath() + "*";
    List<Metadata> metadata =
        FileSystems.match(Collections.singletonList(pattern)).get(0).metadata();
    assertTrue(metadata.size() >= 2);
  }

  @Test
  public void testWriteWithDirectWriteByteThreshold() {
    FileIO.Write<Void, String> write =
        FileIO.<String>write().to("/tmp/x").via(TextIO.sink()).withDirectWriteByteThreshold(1000);
    assertEquals(Long.valueOf(1000), write.getDirectWriteByteThreshold());
  }

  static void checkFileContents(File rootDir, String prefix, List<String> inputs)
      throws IOException {
    List<File> outputFiles = Lists.newArrayList();
    final String pattern = new File(rootDir, prefix).getAbsolutePath() + "*";
    List<Metadata> metadata =
        FileSystems.match(Collections.singletonList(pattern)).get(0).metadata();
    for (Metadata meta : metadata) {
      outputFiles.add(new File(meta.resourceId().toString()));
    }
    assertFalse("Should have produced at least 1 output file", outputFiles.isEmpty());

    List<String> actual = Lists.newArrayList();
    for (File outputFile : outputFiles) {
      List<String> actualShard = Lists.newArrayList();
      try (BufferedReader reader =
          Files.newBufferedReader(outputFile.toPath(), StandardCharsets.UTF_8)) {
        String line;
        while ((line = reader.readLine()) != null) {
          actualShard.add(line);
        }
      }
      actual.addAll(actualShard);
    }
    assertThat(actual, containsInAnyOrder(inputs.toArray()));
  }
}
