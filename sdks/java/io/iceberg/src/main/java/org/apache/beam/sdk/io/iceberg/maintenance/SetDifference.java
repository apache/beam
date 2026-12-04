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
package org.apache.beam.sdk.io.iceberg.maintenance;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkState;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Selects the files that can be deleted: the deletion candidates ({@link FileInfo#getReachable()}
 * is false) that no reachable file matches.
 *
 * <p>The input is every file the operation considered: the files reachable from table state that
 * must be preserved, and the deletion candidates. Files are keyed by a {@link Policy}, and the
 * files sharing a key are combined by the policy, which decides the candidates to delete. Combining
 * with {@link Combine#perKey} lets runners combine files before the shuffle (combiner lifting), so
 * files referenced many times, such as data files that are live in several manifests, cost at most
 * one small accumulator per key and bundle in the shuffle.
 *
 * <p>{@link #exactLocations()} matches files the way Iceberg's Spark {@code ExpireSnapshots} action
 * does: by exact location, within one table. A candidate is protected only by a reachable file of
 * the same table with the same location string. Running several tables through one transform gives
 * the same result as running each table alone; files shared between tables are protected by the
 * table's {@code gc.enabled} property, not by matching. It emits each location at most once, which
 * also removes duplicate candidates such as a Puffin file that holds several deletion vectors. Only
 * the location is compared, not the file category, as in Iceberg core's own reachability cleanup;
 * this protects at least the files that comparing both would.
 *
 * <p>Metrics: {@code candidatesEmitted} counts emitted candidates, and {@code candidatesProtected}
 * counts keys whose candidates were all protected. Both are attempted values, so retried bundles
 * may be counted more than once.
 */
class SetDifference extends PTransform<PCollection<FileInfo>, PCollection<FileInfo>> {

  static final String CANDIDATES_PROTECTED = "candidatesProtected";
  static final String CANDIDATES_EMITTED = "candidatesEmitted";

  /**
   * Decides how files are matched, and which candidates the files sharing a key emit.
   *
   * <p>A policy is a {@link CombineFn} over the files that share a {@link #key}. Its accumulators
   * must be mergeable in any order, since runners may combine parts of a key's files on different
   * workers before merging them.
   *
   * @param <AccumT> the accumulator type
   */
  abstract static class Policy<AccumT> extends CombineFn<FileInfo, AccumT, Decision> {

    /** Returns the key under which {@code file} is matched against other files. */
    abstract KV<String, String> key(FileInfo file);

    /**
     * Returns the coder for accumulators, which runners use when they combine before the shuffle.
     * Required, so that no policy falls back to a registry coder such as Java serialization.
     */
    @Override
    public abstract Coder<AccumT> getAccumulatorCoder(
        CoderRegistry registry, Coder<FileInfo> inputCoder);

    @Override
    public final Coder<Decision> getDefaultOutputCoder(
        CoderRegistry registry, Coder<FileInfo> inputCoder) {
      return new DecisionCoder(inputCoder);
    }
  }

  /** The outcome of combining the files that share a key. */
  static final class Decision {
    private final List<FileInfo> toDelete;
    private final boolean hadCandidates;

    /**
     * @param toDelete the candidates to delete: distinct files of the key that are not reachable
     * @param hadCandidates whether the key had any candidates, deleted or not
     */
    Decision(List<FileInfo> toDelete, boolean hadCandidates) {
      this.toDelete = toDelete;
      this.hadCandidates = hadCandidates;
    }

    List<FileInfo> toDelete() {
      return toDelete;
    }

    boolean hadCandidates() {
      return hadCandidates;
    }
  }

  private final Policy<?> policy;

  private SetDifference(Policy<?> policy) {
    this.policy = policy;
  }

  /** Matches files by exact location within one table, like Spark's {@code ExpireSnapshots}. */
  static SetDifference exactLocations() {
    return new SetDifference(new ExactLocationPolicy());
  }

  /** Matches files with {@code policy}. */
  static SetDifference withPolicy(Policy<?> policy) {
    return new SetDifference(policy);
  }

  @Override
  public PCollection<FileInfo> expand(PCollection<FileInfo> files) {
    Coder<FileInfo> fileInfoCoder = files.getCoder();
    Policy<?> policy = this.policy;
    return files
        .apply(
            "Key",
            WithKeys.of((SerializableFunction<FileInfo, KV<String, String>>) policy::key)
                .withKeyType(
                    TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings())))
        .setCoder(KvCoder.of(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()), fileInfoCoder))
        .apply("Combine", Combine.perKey(policy))
        .apply("Emit", ParDo.of(new EmitFn(policy.toString())))
        .setCoder(fileInfoCoder);
  }

  private static class EmitFn extends DoFn<KV<KV<String, String>, Decision>, FileInfo> {
    private final String policyName;
    private final Counter candidatesProtected =
        Metrics.counter(SetDifference.class, CANDIDATES_PROTECTED);
    private final Counter candidatesEmitted =
        Metrics.counter(SetDifference.class, CANDIDATES_EMITTED);

    EmitFn(String policyName) {
      this.policyName = policyName;
    }

    @ProcessElement
    public void processElement(
        @Element KV<KV<String, String>, Decision> decision, OutputReceiver<FileInfo> output) {
      List<FileInfo> toDelete = decision.getValue().toDelete();
      for (FileInfo file : toDelete) {
        checkState(
            !file.getReachable(),
            "Policy %s chose reachable file %s for deletion",
            policyName,
            file.getPath());
        output.output(file);
      }
      candidatesEmitted.inc(toDelete.size());
      if (toDelete.isEmpty() && decision.getValue().hadCandidates()) {
        candidatesProtected.inc();
      }
    }
  }

  /** Encodes a {@link Decision} with the coder of the input files. */
  private static class DecisionCoder extends CustomCoder<Decision> {
    private final Coder<List<FileInfo>> filesCoder;

    DecisionCoder(Coder<FileInfo> fileInfoCoder) {
      this.filesCoder = ListCoder.of(fileInfoCoder);
    }

    @Override
    public void encode(Decision decision, OutputStream outStream) throws IOException {
      filesCoder.encode(decision.toDelete(), outStream);
      BooleanCoder.of().encode(decision.hadCandidates(), outStream);
    }

    @Override
    public Decision decode(InputStream inStream) throws IOException {
      List<FileInfo> toDelete = filesCoder.decode(inStream);
      return new Decision(toDelete, BooleanCoder.of().decode(inStream));
    }
  }

  /**
   * Matches files by table and exact location. A key's candidate is deleted unless the key has a
   * reachable file.
   *
   * <p>The accumulator has a constant size: whether any file was reachable, whether any was a
   * candidate, and one candidate, which is dropped once a reachable file is seen.
   */
  static class ExactLocationPolicy extends Policy<ExactLocationPolicy.Accumulator> {

    /** Returns the table identifier and the exact location. */
    @Override
    KV<String, String> key(FileInfo file) {
      return KV.of(file.getTableIdentifier(), file.getPath());
    }

    @Override
    public Accumulator createAccumulator() {
      return new Accumulator();
    }

    @Override
    public Accumulator addInput(Accumulator accumulator, FileInfo file) {
      if (file.getReachable()) {
        accumulator.anyReachable = true;
        accumulator.candidate = null;
      } else {
        accumulator.anyCandidate = true;
        if (!accumulator.anyReachable && accumulator.candidate == null) {
          accumulator.candidate = file;
        }
      }
      return accumulator;
    }

    @Override
    public Accumulator mergeAccumulators(Iterable<Accumulator> accumulators) {
      Accumulator merged = new Accumulator();
      for (Accumulator accumulator : accumulators) {
        merged.anyReachable |= accumulator.anyReachable;
        merged.anyCandidate |= accumulator.anyCandidate;
        if (merged.candidate == null) {
          merged.candidate = accumulator.candidate;
        }
      }
      if (merged.anyReachable) {
        merged.candidate = null;
      }
      return merged;
    }

    /**
     * Returns the key's candidate, unless the key has a reachable file. All files of a key share
     * the table and location, so any candidate represents the file.
     */
    @Override
    public Decision extractOutput(Accumulator accumulator) {
      FileInfo candidate = accumulator.candidate;
      List<FileInfo> toDelete =
          accumulator.anyReachable || candidate == null
              ? Collections.emptyList()
              : Collections.singletonList(candidate);
      return new Decision(toDelete, accumulator.anyCandidate);
    }

    @Override
    public Coder<Accumulator> getAccumulatorCoder(
        CoderRegistry registry, Coder<FileInfo> inputCoder) {
      return new AccumulatorCoder(inputCoder);
    }

    @Override
    public String toString() {
      return "ExactLocationPolicy";
    }

    /** The mutable accumulator of {@link ExactLocationPolicy}. */
    static final class Accumulator {
      boolean anyReachable;
      boolean anyCandidate;
      @Nullable FileInfo candidate;
    }

    private static class AccumulatorCoder extends CustomCoder<Accumulator> {
      private final Coder<@Nullable FileInfo> candidateCoder;

      AccumulatorCoder(Coder<FileInfo> fileInfoCoder) {
        this.candidateCoder = NullableCoder.of(fileInfoCoder);
      }

      @Override
      public void encode(Accumulator accumulator, OutputStream outStream) throws IOException {
        BooleanCoder.of().encode(accumulator.anyReachable, outStream);
        BooleanCoder.of().encode(accumulator.anyCandidate, outStream);
        candidateCoder.encode(accumulator.candidate, outStream);
      }

      @Override
      public Accumulator decode(InputStream inStream) throws IOException {
        Accumulator accumulator = new Accumulator();
        accumulator.anyReachable = BooleanCoder.of().decode(inStream);
        accumulator.anyCandidate = BooleanCoder.of().decode(inStream);
        accumulator.candidate = candidateCoder.decode(inStream);
        return accumulator;
      }
    }
  }
}
