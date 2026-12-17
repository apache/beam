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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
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
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PInput;
import org.apache.beam.sdk.values.POutput;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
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
 * <p>Metrics: {@code candidatesEmitted} counts emitted candidates, {@code candidatesProtected}
 * counts keys whose candidates were all protected by reachable files, and {@code
 * candidatesConflicting} counts keys whose policy reported conflicts; a key is counted by at most
 * one of the last two. All are attempted values, so retried bundles may be counted more than once.
 *
 * <p>A policy may also report conflicts: candidates it kept because it could not decide whether a
 * reachable file matches them. Such a policy ({@link Policy#reportsConflicts()}) must be applied
 * with {@link #withConflicts}, which also emits the conflicts, so that an operation can act on them
 * before deleting anything.
 */
class SetDifference extends PTransform<PCollection<FileInfo>, PCollection<FileInfo>> {

  static final String CANDIDATES_PROTECTED = "candidatesProtected";
  static final String CANDIDATES_EMITTED = "candidatesEmitted";
  static final String CANDIDATES_CONFLICTING = "candidatesConflicting";

  private static final TupleTag<FileInfo> DELETIONS = new TupleTag<FileInfo>() {};
  private static final TupleTag<KV<String, String>> CONFLICTS =
      new TupleTag<KV<String, String>>() {};

  /**
   * Decides how files are matched, and which candidates the files sharing a key emit.
   *
   * <p>A policy is a {@link CombineFn} over the files of one table that share a {@link #key}. Files
   * of different tables never share a key. Its accumulators must be mergeable in any order, since
   * runners may combine parts of a key's files on different workers before merging them.
   *
   * @param <AccumT> the accumulator type
   */
  abstract static class Policy<AccumT> extends CombineFn<FileInfo, AccumT, Decision> {

    /**
     * Returns the key under which {@code file} is matched against the other files of its table,
     * such as its location.
     */
    abstract String key(FileInfo file);

    /**
     * Whether this policy may report conflicts. Such a policy keeps conflicting candidates on the
     * understanding that the caller acts on the conflicts, so it must be applied with {@link
     * SetDifference#withConflicts}. Defaults to false.
     */
    boolean reportsConflicts() {
      return false;
    }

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
    private final List<String> conflicts;

    /**
     * @param toDelete the candidates to delete: distinct files of the key that are not reachable
     * @param hadCandidates whether the key had any candidates, deleted or not
     */
    Decision(List<FileInfo> toDelete, boolean hadCandidates) {
      this(toDelete, hadCandidates, Collections.emptyList());
    }

    /**
     * @param toDelete the candidates to delete: distinct files of the key that are not reachable
     * @param hadCandidates whether the key had any candidates, deleted or not
     * @param conflicts distinct descriptions of why candidates of the key were kept without the
     *     policy being able to decide whether a reachable file matches them; empty if none
     */
    Decision(List<FileInfo> toDelete, boolean hadCandidates, List<String> conflicts) {
      this.toDelete = toDelete;
      this.hadCandidates = hadCandidates;
      this.conflicts = conflicts;
    }

    List<FileInfo> toDelete() {
      return toDelete;
    }

    boolean hadCandidates() {
      return hadCandidates;
    }

    List<String> conflicts() {
      return conflicts;
    }
  }

  /** The outputs of {@link WithConflicts}. */
  static final class Result implements POutput {
    private final Pipeline pipeline;
    private final PCollection<FileInfo> deletions;
    private final PCollection<KV<String, String>> conflicts;

    private Result(
        Pipeline pipeline,
        PCollection<FileInfo> deletions,
        PCollection<KV<String, String>> conflicts) {
      this.pipeline = pipeline;
      this.deletions = deletions;
      this.conflicts = conflicts;
    }

    /** The candidates to delete, as {@link SetDifference} emits them. */
    PCollection<FileInfo> deletions() {
      return deletions;
    }

    /** The distinct conflicts the policy reported, keyed by table identifier. */
    PCollection<KV<String, String>> conflicts() {
      return conflicts;
    }

    @Override
    public Pipeline getPipeline() {
      return pipeline;
    }

    @Override
    public Map<TupleTag<?>, PValue> expand() {
      return ImmutableMap.of(DELETIONS, deletions, CONFLICTS, conflicts);
    }

    @Override
    public void finishSpecifyingOutput(
        String transformName, PInput input, PTransform<?, ?> transform) {}
  }

  /**
   * Like {@link SetDifference}, but also emits the distinct conflicts of each table that the policy
   * reports. A table-wide conflict, such as listing a table under a different authority than its
   * metadata uses, is reported by every key; removing duplicates before the shuffle keeps it to one
   * element per table.
   */
  static final class WithConflicts extends PTransform<PCollection<FileInfo>, Result> {
    private final Policy<?> policy;

    private WithConflicts(Policy<?> policy) {
      this.policy = policy;
    }

    @Override
    public Result expand(PCollection<FileInfo> files) {
      Result result = SetDifference.expand(files, policy, true);
      return new Result(
          files.getPipeline(),
          result.deletions(),
          result.conflicts().apply("DistinctConflicts", Distinct.create()));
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

  /**
   * Matches files with {@code policy}.
   *
   * @throws IllegalArgumentException if {@code policy} reports conflicts, which this transform
   *     would drop; use {@link #withConflicts} for such a policy
   */
  static SetDifference withPolicy(Policy<?> policy) {
    checkArgumentNotNull(policy, "policy must not be null");
    checkArgument(
        !policy.reportsConflicts(),
        "Policy %s reports conflicts; apply it with SetDifference.withConflicts",
        policy);
    return new SetDifference(policy);
  }

  /** Matches files with {@code policy}, and also emits the conflicts that it reports. */
  static WithConflicts withConflicts(Policy<?> policy) {
    checkArgumentNotNull(policy, "policy must not be null");
    return new WithConflicts(policy);
  }

  @Override
  public PCollection<FileInfo> expand(PCollection<FileInfo> files) {
    return expand(files, policy, false).deletions();
  }

  /**
   * @param allowConflicts whether the policy may report conflicts; if not, a conflict fails the
   *     bundle, as a policy that reports conflicts without declaring {@link
   *     Policy#reportsConflicts()} would otherwise have them dropped
   */
  private static Result expand(
      PCollection<FileInfo> files, Policy<?> policy, boolean allowConflicts) {
    Coder<FileInfo> fileInfoCoder = files.getCoder();
    PCollectionTuple emitted =
        files
            .apply(
                "Key",
                // Files are matched within their table only, by construction.
                WithKeys.of(
                        (SerializableFunction<FileInfo, KV<String, String>>)
                            file -> KV.of(file.getTableIdentifier(), policy.key(file)))
                    .withKeyType(
                        TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings())))
            .setCoder(
                KvCoder.of(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()), fileInfoCoder))
            .apply("Combine", Combine.perKey(policy))
            .apply(
                "Emit",
                ParDo.of(new EmitFn(policy.toString(), allowConflicts))
                    .withOutputTags(DELETIONS, TupleTagList.of(CONFLICTS)));
    return new Result(
        files.getPipeline(),
        emitted.get(DELETIONS).setCoder(fileInfoCoder),
        emitted.get(CONFLICTS).setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of())));
  }

  private static class EmitFn extends DoFn<KV<KV<String, String>, Decision>, FileInfo> {
    private final String policyName;
    private final boolean allowConflicts;
    private final Counter candidatesProtected =
        Metrics.counter(SetDifference.class, CANDIDATES_PROTECTED);
    private final Counter candidatesEmitted =
        Metrics.counter(SetDifference.class, CANDIDATES_EMITTED);
    private final Counter candidatesConflicting =
        Metrics.counter(SetDifference.class, CANDIDATES_CONFLICTING);

    EmitFn(String policyName, boolean allowConflicts) {
      this.policyName = policyName;
      this.allowConflicts = allowConflicts;
    }

    @ProcessElement
    public void processElement(
        @Element KV<KV<String, String>, Decision> decision, MultiOutputReceiver output) {
      List<String> conflicts = decision.getValue().conflicts();
      checkState(
          allowConflicts || conflicts.isEmpty(),
          "Policy %s reported conflicts without declaring reportsConflicts(): %s",
          policyName,
          conflicts);
      List<FileInfo> toDelete = decision.getValue().toDelete();
      for (FileInfo file : toDelete) {
        checkState(
            !file.getReachable(),
            "Policy %s chose reachable file %s for deletion",
            policyName,
            file.getPath());
        output.get(DELETIONS).output(file);
      }
      candidatesEmitted.inc(toDelete.size());
      if (toDelete.isEmpty() && conflicts.isEmpty() && decision.getValue().hadCandidates()) {
        candidatesProtected.inc();
      }
      if (!conflicts.isEmpty()) {
        candidatesConflicting.inc();
        String tableIdentifier = decision.getKey().getKey();
        for (String conflict : conflicts) {
          output.get(CONFLICTS).output(KV.of(tableIdentifier, conflict));
        }
      }
    }
  }

  /** Encodes a {@link Decision} with the coder of the input files. */
  private static class DecisionCoder extends CustomCoder<Decision> {
    private static final Coder<List<String>> CONFLICTS_CODER = ListCoder.of(StringUtf8Coder.of());

    private final Coder<List<FileInfo>> filesCoder;

    DecisionCoder(Coder<FileInfo> fileInfoCoder) {
      this.filesCoder = ListCoder.of(fileInfoCoder);
    }

    @Override
    public void encode(Decision decision, OutputStream outStream) throws IOException {
      filesCoder.encode(decision.toDelete(), outStream);
      BooleanCoder.of().encode(decision.hadCandidates(), outStream);
      CONFLICTS_CODER.encode(decision.conflicts(), outStream);
    }

    @Override
    public Decision decode(InputStream inStream) throws IOException {
      List<FileInfo> toDelete = filesCoder.decode(inStream);
      boolean hadCandidates = BooleanCoder.of().decode(inStream);
      return new Decision(toDelete, hadCandidates, CONFLICTS_CODER.decode(inStream));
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

    /** Returns the exact location. */
    @Override
    String key(FileInfo file) {
      return file.getPath();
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
