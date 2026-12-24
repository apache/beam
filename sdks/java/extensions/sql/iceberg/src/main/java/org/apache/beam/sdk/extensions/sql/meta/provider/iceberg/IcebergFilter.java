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
package org.apache.beam.sdk.extensions.sql.meta.provider.iceberg;

import static org.apache.beam.sdk.io.iceberg.FilterUtils.SUPPORTED_OPS;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind.AND;
import static org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind.OR;

import com.google.common.base.MoreObjects;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.beam.sdk.extensions.sql.meta.BeamSqlTableFilter;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.plan.RelOptUtil;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexCall;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexInputRef;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexUnknownAs;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.ImmutableBitSet;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.Sarg;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.commons.lang3.tuple.Pair;
import org.checkerframework.checker.nullness.qual.Nullable;

public class IcebergFilter implements BeamSqlTableFilter {
  /**
   * Column {@link SqlTypeName}s whose literals {@link org.apache.beam.sdk.io.iceberg.FilterUtils}
   * can convert in {@code SEARCH(Sarg)} predicates.
   */
  private static final ImmutableSet<SqlTypeName> SUPPORTED_SEARCH_COLUMN_TYPES =
      ImmutableSet.of(
          SqlTypeName.BOOLEAN,
          SqlTypeName.INTEGER,
          SqlTypeName.BIGINT,
          SqlTypeName.FLOAT,
          SqlTypeName.REAL,
          SqlTypeName.DOUBLE,
          SqlTypeName.CHAR,
          SqlTypeName.VARCHAR,
          SqlTypeName.DATE,
          SqlTypeName.TIME,
          SqlTypeName.TIMESTAMP);

  private @Nullable List<RexNode> supported;
  private @Nullable List<RexNode> unsupported;
  private final List<RexNode> predicateCNF;
  private final @Nullable ImmutableBitSet pushableColumns;

  public IcebergFilter(List<RexNode> predicateCNF) {
    this(predicateCNF, null);
  }

  /** Leaves unsupported every predicate on a column outside {@code pushableColumns}, if set. */
  IcebergFilter(List<RexNode> predicateCNF, @Nullable ImmutableBitSet pushableColumns) {
    this.predicateCNF = predicateCNF;
    this.pushableColumns = pushableColumns;
  }

  private void maybeInitialize() {
    if (supported != null && unsupported != null) {
      return;
    }
    ImmutableList.Builder<RexNode> supportedBuilder = ImmutableList.builder();
    ImmutableList.Builder<RexNode> unsupportedBuilder = ImmutableList.builder();
    for (RexNode node : predicateCNF) {
      if (!node.getType().getSqlTypeName().equals(SqlTypeName.BOOLEAN)) {
        throw new IllegalArgumentException(
            "Predicate node '"
                + node.getClass().getSimpleName()
                + "' should be a boolean expression, but was: "
                + node.getType().getSqlTypeName());
      }

      if ((pushableColumns == null || pushableColumns.contains(RelOptUtil.InputFinder.bits(node)))
          && isSupported(node).getLeft()) {
        supportedBuilder.add(node);
      } else {
        unsupportedBuilder.add(node);
      }
    }
    supported = supportedBuilder.build();
    unsupported = unsupportedBuilder.build();
  }

  @Override
  public List<RexNode> getNotSupported() {
    maybeInitialize();
    return checkStateNotNull(unsupported);
  }

  @Override
  public int numSupported() {
    maybeInitialize();
    return BeamSqlTableFilter.expressionsInFilter(checkStateNotNull(supported));
  }

  public List<RexNode> getSupported() {
    maybeInitialize();
    return checkStateNotNull(supported);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(IcebergFilter.class)
        .add(
            "supported",
            checkStateNotNull(supported).stream()
                .map(RexNode::toString)
                .collect(Collectors.joining()))
        .add(
            "unsupported",
            checkStateNotNull(unsupported).stream()
                .map(RexNode::toString)
                .collect(Collectors.joining()))
        .toString();
  }

  /**
   * Check whether a {@code RexNode} is supported. As of right now Iceberg supports: 1. Complex
   * predicates (both conjunction and disjunction). 2. Comparison between a column and a literal.
   *
   * @param node A node to check for predicate push-down support.
   * @return A pair containing a boolean whether an expression is supported and the number of input
   *     references used by the expression.
   */
  private Pair<Boolean, Integer> isSupported(RexNode node) {
    return isSupported(node, true);
  }

  private Pair<Boolean, Integer> isSupported(RexNode node, boolean allowSearch) {
    int numberOfInputRefs = 0;
    boolean isSupported = true;

    if (node instanceof RexCall) {
      RexCall compositeNode = (RexCall) node;
      if (node.getKind() == SqlKind.SEARCH) {
        return allowSearch ? isSupportedSearch(compositeNode) : Pair.of(false, 0);
      } else if (!SUPPORTED_OPS.contains(node.getKind())) {
        isSupported = false;
      } else {
        boolean isLogical = node.getKind().belongsTo(ImmutableSet.of(AND, OR));
        for (RexNode operand : compositeNode.getOperands()) {
          // All operands must be supported for a parent node to be supported.
          Pair<Boolean, Integer> childSupported = isSupported(operand, allowSearch && isLogical);
          if (!isLogical) {
            numberOfInputRefs += childSupported.getRight();
          }
          // Predicate functions with multiple columns are unsupported.
          isSupported = isSupported && numberOfInputRefs < 2 && childSupported.getLeft();
        }
      }
    } else if (node instanceof RexInputRef) {
      numberOfInputRefs = 1;
    } else if (node instanceof RexLiteral) {
      // RexLiterals are expected, but no action is needed.
    } else {
      throw new UnsupportedOperationException(
          "Encountered an unexpected node type: " + node.getClass().getSimpleName());
    }

    return Pair.of(isSupported, numberOfInputRefs);
  }

  /**
   * Calcite folds {@code IN} / {@code NOT IN} (and equivalent disjunctions) into {@code
   * SEARCH(expr, Sarg[...])}. {@link IcebergTable} expands point-set and complemented point-set
   * {@link Sarg}s back into {@code IN} / {@code NOT IN} / {@code =} / {@code <>} (and {@code IS
   * NULL} when {@code nullAs == TRUE}), which {@link org.apache.beam.sdk.io.iceberg.FilterUtils}
   * supports for bare column references of supported scalar types.
   */
  private Pair<Boolean, Integer> isSupportedSearch(RexCall searchCall) {
    List<RexNode> operands = searchCall.getOperands();
    if (operands.size() != 2
        || !(operands.get(0) instanceof RexInputRef)
        || !(operands.get(1) instanceof RexLiteral)
        || ((RexLiteral) operands.get(1)).getTypeName() != SqlTypeName.SARG
        || !isCompatibleSearchType(
            operands.get(0).getType().getSqlTypeName(),
            operands.get(1).getType().getSqlTypeName())) {
      return Pair.of(false, 0);
    }
    Sarg<?> sarg = ((RexLiteral) operands.get(1)).getValueAs(Sarg.class);
    boolean sargSupported =
        sarg != null
            && sarg.nullAs != RexUnknownAs.FALSE
            && !sarg.rangeSet.isEmpty()
            && (sarg.isPoints()
                || (!sarg.rangeSet.complement().isEmpty() && sarg.isComplementedPoints()));
    return Pair.of(sargSupported, 1);
  }

  private static boolean isCompatibleSearchType(SqlTypeName columnType, SqlTypeName sargType) {
    if (!SUPPORTED_SEARCH_COLUMN_TYPES.contains(columnType)
        || !SUPPORTED_SEARCH_COLUMN_TYPES.contains(sargType)) {
      return false;
    }
    if (columnType == sargType) {
      return true;
    }
    if (columnType.getFamily() == SqlTypeFamily.CHARACTER
        && sargType.getFamily() == SqlTypeFamily.CHARACTER) {
      return true;
    }
    return (columnType == SqlTypeName.FLOAT || columnType == SqlTypeName.REAL)
        && (sargType == SqlTypeName.FLOAT || sargType == SqlTypeName.REAL);
  }
}
