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
package org.apache.beam.runners.spark.structuredstreaming.translation;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.runners.spark.SparkCommonPipelineOptions;
import org.apache.beam.runners.spark.structuredstreaming.translation.batch.PipelineTranslatorBatch;
import org.apache.beam.runners.spark.structuredstreaming.translation.batch.PipelineTranslatorCommon;
import org.apache.beam.runners.spark.structuredstreaming.translation.batch.functions.SideInputValues;
import org.apache.beam.runners.spark.structuredstreaming.translation.batch.functions.SparkSideInputReader;
import org.apache.beam.runners.spark.structuredstreaming.translation.streaming.GroupByKeyStreamingTranslator;
import org.apache.beam.runners.spark.structuredstreaming.translation.streaming.ReadUnboundedTranslator;
import org.apache.beam.runners.spark.structuredstreaming.translation.streaming.StatefulParDoStreamingTranslator;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.runners.TransformHierarchy.Node;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.reflect.DoFnSignature;
import org.apache.beam.sdk.transforms.reflect.DoFnSignatures;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.Never.NeverTrigger;
import org.apache.beam.sdk.util.construction.SplittableParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollection.IsBounded;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.PInput;
import org.apache.beam.sdk.values.POutput;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.beam.sdk.values.WindowingStrategy.AccumulationMode;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Pipeline translator for streaming pipelines on Spark 4. It extends the common registry to reuse
 * the stateless ParDo, Window.Assign, Flatten, Reshuffle and Combine.GroupedValues translators,
 * which are safe on a streaming Dataset. Unsupported primitives fail at translation.
 */
@Internal
public class PipelineTranslatorStreaming extends PipelineTranslatorCommon {

  @SuppressWarnings("rawtypes")
  private static final TransformTranslator READ_UNBOUNDED = new ReadUnboundedTranslator<>();

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static final TransformTranslator STATEFUL_PAR_DO =
      new StatefulParDoStreamingTranslator<Object, Object, Object>() {
        @Override
        protected void translate(
            ParDo.MultiOutput<KV<Object, Object>, Object> transform, Context cxt) {
          PCollection<?> input = (PCollection<?>) cxt.getInput();
          checkNotMergingWindows(input.getWindowingStrategy(), "Stateful ParDo");
          super.translate(transform, cxt);
        }
      };

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static final TransformTranslator GROUP_BY_KEY =
      new GroupByKeyStreamingTranslator<Object, Object>() {
        @Override
        protected void translate(GroupByKey<Object, Object> transform, Context cxt) {
          PCollection<?> input = (PCollection<?>) cxt.getInput();
          checkSupportedGroupByKey(input);
          super.translate(transform, cxt);
        }
      };

  private static final String NOT_SUPPORTED =
      " is not supported by the Spark 4 streaming runner yet, see"
          + " https://github.com/apache/beam/issues/36841";

  private final Map<PCollection<?>, Broadcast<SideInputValues<?>>> sideInputs = new HashMap<>();

  /** PCollections consumed only to feed side input views. */
  private Set<PCollection<?>> viewOnly = Collections.emptySet();

  /**
   * Computes bounded side inputs in a batch pre-pass and broadcasts them; transforms that only feed
   * a view are skipped in streaming, and a restart recomputes them.
   */
  @Override
  public void prepareSideInputs(
      Pipeline pipeline, SparkSession session, SparkCommonPipelineOptions options) {
    List<Node> nodes = primitives(pipeline);
    Set<PCollection<?>> bounded = new HashSet<>();
    Set<PCollection<?>> allViews = new HashSet<>();
    for (Node node : nodes) {
      if (bounded.containsAll(node.getInputs().values())) {
        for (PCollection<?> out : node.getOutputs().values()) {
          if (out.isBounded() == IsBounded.BOUNDED) {
            bounded.add(out);
          }
        }
      }
      PTransform<?, ?> transform = node.getTransform();
      if (transform instanceof ParDo.MultiOutput) {
        ParDo.MultiOutput<?, ?> parDo = (ParDo.MultiOutput<?, ?>) transform;
        for (PCollectionView<?> view : parDo.getSideInputs().values()) {
          PCollection<?> viewPCol = checkStateNotNull(view.getPCollection());
          if (!bounded.contains(viewPCol)) {
            throw unsupportedSideInput(node, parDo, viewPCol);
          }
          allViews.add(viewPCol);
        }
      }
    }
    if (allViews.isEmpty()) {
      return;
    }

    viewOnly = viewOnly(nodes, allViews);
    List<PCollectionView<?>> targetViews = new ArrayList<>();
    Set<PCollection<?>> targets = new LinkedHashSet<>();
    for (Node node : nodes) {
      PTransform<?, ?> transform = node.getTransform();
      if (transform instanceof ParDo.MultiOutput && shouldTranslate(node)) {
        for (PCollectionView<?> view :
            ((ParDo.MultiOutput<?, ?>) transform).getSideInputs().values()) {
          targetViews.add(view);
          targets.add(checkStateNotNull(view.getPCollection()));
        }
      }
    }
    if (targets.isEmpty()) {
      return;
    }
    SparkSideInputReader.validateMaterializations(targetViews);

    Set<PCollection<?>> needed = new HashSet<>(targets);
    Set<Node> expand = new HashSet<>();
    for (int i = nodes.size() - 1; i >= 0; i--) {
      Node node = nodes.get(i);
      if (!Collections.disjoint(node.getOutputs().values(), needed)) {
        PTransform<?, ?> transform = node.getTransform();
        if (transform instanceof ParDo.MultiOutput) {
          DoFnSignature signature =
              DoFnSignatures.signatureForDoFn(((ParDo.MultiOutput<?, ?>) transform).getFn());
          if (signature.processElement().isSplittable()) {
            throw new UnsupportedOperationException(
                "Splittable DoFn (" + signature.fnClass().getName() + ")" + NOT_SUPPORTED);
          }
        }
        needed.addAll(node.getInputs().values());
        for (PCollection<?> out : node.getOutputs().values()) {
          if (targets.contains(out)) {
            for (Node enc = node.getEnclosingNode();
                enc != null && !enc.isRootNode();
                enc = enc.getEnclosingNode()) {
              if (!enc.getOutputs().containsValue(out)) {
                expand.add(enc);
              }
            }
          }
        }
      }
    }

    TranslationState state =
        new PipelineTranslatorBatch() {
          @Override
          protected boolean shouldTranslate(Node node) {
            return !expand.contains(node)
                && !Collections.disjoint(node.getOutputs().values(), needed);
          }
        }.translateState(pipeline, session, options);
    for (PCollection<?> target : targets) {
      sideInputs.put(
          target,
          (Broadcast)
              state.getSideInputBroadcast(
                  (PCollection) target, SideInputValues.loader((PCollection) target)));
    }
    // TODO(https://github.com/apache/beam/issues/40243): Unpersist pre-pass cached Datasets.
  }

  private static UnsupportedOperationException unsupportedSideInput(
      Node node, ParDo.MultiOutput<?, ?> parDo, PCollection<?> viewPCol) {
    for (Node enc = node.getEnclosingNode(); enc != null; enc = enc.getEnclosingNode()) {
      PTransform<?, ?> t = enc.getTransform();
      if (t instanceof Combine.Globally
          && ((Combine.Globally<?, ?>) t).isInsertDefault()
          && !enc.getInputs().containsValue(viewPCol)) {
        return new UnsupportedOperationException(
            "Combine.globally() with a default value (use withoutDefaults())" + NOT_SUPPORTED);
      }
    }
    return new UnsupportedOperationException(
        "Side input over an unbounded PCollection ("
            + DoFnSignatures.signatureForDoFn(parDo.getFn()).fnClass().getName()
            + ")"
            + NOT_SUPPORTED);
  }

  private static List<Node> primitives(Pipeline pipeline) {
    List<Node> nodes = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(Node node) {
            PTransform<?, ?> transform = node.getTransform();
            if (transform != null
                && !transform.getClass().equals(View.CreatePCollectionView.class)) {
              nodes.add(node);
            }
          }
        });
    return nodes;
  }

  private static Set<PCollection<?>> viewOnly(List<Node> primitives, Set<PCollection<?>> views) {
    Set<PCollection<?>> live = new HashSet<>();
    Set<PCollection<?>> consumed = new HashSet<>();
    for (int i = primitives.size() - 1; i >= 0; i--) {
      Node node = primitives.get(i);
      Collection<PCollection<?>> outputs = node.getOutputs().values();
      boolean runs = outputs.isEmpty();
      for (PCollection<?> out : outputs) {
        runs |= !consumed.contains(out) || live.contains(out);
      }
      PTransform<?, ?> transform = checkStateNotNull(node.getTransform());
      for (Map.Entry<TupleTag<?>, PCollection<?>> in : node.getInputs().entrySet()) {
        consumed.add(in.getValue());
        if (runs
            && !(transform.getAdditionalInputs().containsKey(in.getKey())
                && views.contains(in.getValue()))) {
          live.add(in.getValue());
        }
      }
    }
    consumed.removeAll(live);
    return consumed;
  }

  @Override
  protected boolean shouldTranslate(Node node) {
    return node.getOutputs().isEmpty() || !viewOnly.containsAll(node.getOutputs().values());
  }

  @Override
  @Nullable
  protected <T> Broadcast<SideInputValues<T>> precomputedSideInput(PCollection<T> pCollection) {
    return (Broadcast) sideInputs.get(pCollection);
  }

  @Override
  public EvaluationContext translate(
      Pipeline pipeline, SparkSession session, SparkCommonPipelineOptions options) {
    viewOnly =
        sideInputs.isEmpty()
            ? Collections.emptySet()
            : viewOnly(primitives(pipeline), sideInputs.keySet());
    return super.translate(pipeline, session, options);
  }

  /** Returns a {@link TransformTranslator} for the given {@link PTransform} if known. */
  @Override
  @Nullable
  protected <InT extends PInput, OutT extends POutput, TransformT extends PTransform<InT, OutT>>
      TransformTranslator<InT, OutT, TransformT> getTransformTranslator(TransformT transform) {

    if (transform instanceof SplittableParDo.PrimitiveUnboundedRead) {
      return READ_UNBOUNDED;
    }

    if (transform instanceof GroupByKey) {
      return GROUP_BY_KEY;
    }

    if (transform instanceof Combine.PerKeyWithHotKeyFanout) {
      throw new UnsupportedOperationException(
          "Combine.perKey().withHotKeyFanout()" + NOT_SUPPORTED);
    }

    if (transform instanceof Combine.PerKey || transform instanceof Combine.Globally) {
      return null;
    }

    if (transform instanceof ParDo.MultiOutput) {
      ParDo.MultiOutput<?, ?> parDo = (ParDo.MultiOutput<?, ?>) transform;
      for (PCollectionView<?> view : parDo.getSideInputs().values()) {
        checkState(
            sideInputs.containsKey(checkStateNotNull(view.getPCollection())),
            "Side input %s was not prepared",
            view);
      }
      DoFnSignature signature = DoFnSignatures.signatureForDoFn(parDo.getFn());
      if (signature.processElement().requiresTimeSortedInput()) {
        throw new UnsupportedOperationException(
            "@RequiresTimeSortedInput (" + signature.fnClass().getName() + ")" + NOT_SUPPORTED);
      }
      if (signature.onWindowExpiration() != null) {
        throw new UnsupportedOperationException(
            "@OnWindowExpiration (" + signature.fnClass().getName() + ")" + NOT_SUPPORTED);
      }
      checkNoProcessingTimeTimers(parDo.getFn(), signature);

      if (signature.usesState() || signature.usesTimers()) {
        return STATEFUL_PAR_DO;
      }
    }

    return super.getTransformTranslator(transform);
  }

  private static void checkNoProcessingTimeTimers(DoFn<?, ?> doFn, DoFnSignature signature) {
    for (DoFnSignature.TimerDeclaration timer : signature.timerDeclarations().values()) {
      TimerSpec spec = DoFnSignatures.getTimerSpecOrThrow(timer, doFn);
      if (spec.getTimeDomain() != TimeDomain.EVENT_TIME) {
        throw new UnsupportedOperationException(
            spec.getTimeDomain() + " timer @TimerId(\"" + timer.id() + "\")" + NOT_SUPPORTED);
      }
    }
    for (DoFnSignature.TimerFamilyDeclaration family :
        signature.timerFamilyDeclarations().values()) {
      TimerSpec spec = DoFnSignatures.getTimerFamilySpecOrThrow(family, doFn);
      if (spec.getTimeDomain() != TimeDomain.EVENT_TIME) {
        throw new UnsupportedOperationException(
            spec.getTimeDomain()
                + " timer family @TimerFamily(\""
                + family.id()
                + "\")"
                + NOT_SUPPORTED);
      }
    }
  }

  private static void checkSupportedGroupByKey(PCollection<?> input) {
    WindowingStrategy<?, ?> strategy = input.getWindowingStrategy();
    checkNotMergingWindows(strategy, "GroupByKey");
    if (!(strategy.getTrigger() instanceof DefaultTrigger
        || strategy.getTrigger() instanceof NeverTrigger)) {
      throw new UnsupportedOperationException(
          "Custom triggers (" + strategy.getTrigger() + ")" + NOT_SUPPORTED);
    }
    if (strategy.getMode() != AccumulationMode.DISCARDING_FIRED_PANES) {
      throw new UnsupportedOperationException("Accumulating fired panes" + NOT_SUPPORTED);
    }
  }

  private static void checkNotMergingWindows(
      WindowingStrategy<?, ?> windowingStrategy, String feature) {
    if (windowingStrategy.needsMerge()) {
      throw new UnsupportedOperationException(feature + " over merging windows" + NOT_SUPPORTED);
    }
  }

  @Override
  protected EvaluationContext createEvaluationContext(
      Collection<? extends EvaluationContext.NamedDataset<?>> leaves,
      Collection<Dataset<?>> cachedDatasets,
      SparkSession session,
      SparkCommonPipelineOptions options) {
    return new StreamingEvaluationContext(leaves, cachedDatasets, session, options);
  }
}
