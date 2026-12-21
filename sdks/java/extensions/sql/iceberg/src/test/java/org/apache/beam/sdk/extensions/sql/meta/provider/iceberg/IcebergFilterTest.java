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

import static org.apache.beam.sdk.extensions.sql.meta.provider.test.TestTableProvider.PUSH_DOWN_OPTION;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.sql.TableUtils;
import org.apache.beam.sdk.extensions.sql.impl.BeamSqlEnv;
import org.apache.beam.sdk.extensions.sql.impl.rel.BeamCalcRel;
import org.apache.beam.sdk.extensions.sql.impl.rel.BeamRelNode;
import org.apache.beam.sdk.extensions.sql.meta.Table;
import org.apache.beam.sdk.extensions.sql.meta.provider.test.TestTableProvider;
import org.apache.beam.sdk.extensions.sql.meta.provider.test.TestTableProvider.PushDownOptions;
import org.apache.beam.sdk.io.iceberg.FilterUtils;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.calcite.v1_40_0.com.google.common.collect.ImmutableRangeSet;
import org.apache.beam.vendor.calcite.v1_40_0.com.google.common.collect.Range;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.avatica.util.ByteString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.plan.RelOptPredicateList;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataType;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexBuilder;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexCall;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexProgram;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexSimplify;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexUnknownAs;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rex.RexUtil;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.DateString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.ImmutableBitSet;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.NlsString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.Sarg;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.TimeString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.TimestampString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test class for {@link IcebergFilter}. */
@RunWith(JUnit4.class)
public class IcebergFilterTest {
  // TODO: add date, time, and datetime fields.
  private static final Schema BASIC_SCHEMA =
      Schema.builder()
          .addInt32Field("unused1")
          .addInt32Field("id")
          .addStringField("name")
          .addInt16Field("unused2")
          .addBooleanField("b")
          .build();

  private BeamSqlEnv sqlEnv;

  @Rule public TestPipeline pipeline = TestPipeline.create();

  @Before
  public void buildUp() {
    TestTableProvider tableProvider = new TestTableProvider();
    Table table = getTable("TEST", PushDownOptions.NONE);
    tableProvider.createTable(table);
    tableProvider.addRows(
        table.getName(),
        row(BASIC_SCHEMA, 100, 1, "one", (short) 100, true),
        row(BASIC_SCHEMA, 200, 2, "two", (short) 200, false));

    sqlEnv =
        BeamSqlEnv.builder(tableProvider)
            .setPipelineOptions(PipelineOptionsFactory.create())
            .build();
  }

  @Test
  public void testIsSupported() {
    ImmutableList<Pair<String, Boolean>> sqlQueries =
        ImmutableList.of(
            Pair.of("select * from TEST where unused1=100", true),
            Pair.of("select * from TEST where unused1 in (100, 200)", true),
            Pair.of("select * from TEST where b", true),
            Pair.of(
                "select * from TEST where unused1>100 and unused1<=200 and id<>1 and (name='two' or id=2)",
                true),
            // IN inside compound predicates is folded into Calcite SEARCH(Sarg) point-set nodes.
            Pair.of("select * from TEST where (b=TRUE and name in ('a', 'b')) or unused1>5", true),
            // NOT(SEARCH) is not supported by FilterUtils.
            Pair.of("select * from TEST where name not in ('a', 'b') or unused1>5", false),
            // Arithmetic, implicit CAST (for INT16), and multi-column predicates are not supported.
            Pair.of("select * from TEST where unused2=200", false),
            Pair.of("select * from TEST where unused1+10=110", false),
            Pair.of("select * from TEST where unused1=unused2 and id=2", false),
            Pair.of("select * from TEST where unused1=unused2 or id=2", false),
            Pair.of("select * from TEST where UPPER(name)='one'", false),
            Pair.of("select * from TEST where unused1+unused2=10", false));

    for (Pair<String, Boolean> query : sqlQueries) {
      String sql = query.getLeft();
      Boolean isSupported = query.getRight();

      BeamRelNode beamRelNode = sqlEnv.parseQuery(sql);
      assertThat(beamRelNode, instanceOf(BeamCalcRel.class));
      IcebergFilter filter =
          new IcebergFilter(((BeamCalcRel) beamRelNode).getProgram().split().right);

      assertThat(
          "Query: '" + sql + "' is expected to be " + (isSupported ? "supported." : "unsupported."),
          filter.getNotSupported().isEmpty() == isSupported);
      if (isSupported) {
        Map<String, Object> readConfig = new HashMap<>();
        IcebergTable.putFilter(readConfig, BASIC_SCHEMA, filter);
        String expr = (String) readConfig.get("filter");
        assertThat("Expected filter expression for query: " + sql, expr, notNullValue());
        assertThat(
            "FilterUtils.convert should parse pushed-down filter for query: " + sql,
            FilterUtils.convert(expr, IcebergUtils.beamSchemaToIcebergSchema(BASIC_SCHEMA)),
            notNullValue());
      }
    }
  }

  @Test
  public void testPredicatesOnUnpushableColumnsAreUnsupported() {
    ImmutableList<Pair<String, Boolean>> sqlQueries =
        ImmutableList.of(
            Pair.of("select * from TEST where id=2", true),
            Pair.of("select * from TEST where unused1>100 and id=2", true),
            Pair.of("select * from TEST where name='two'", false),
            Pair.of("select * from TEST where 'two'=name", false),
            Pair.of("select * from TEST where id=2 or name='two'", false));

    for (Pair<String, Boolean> query : sqlQueries) {
      String sql = query.getLeft();
      BeamRelNode beamRelNode = sqlEnv.parseQuery(sql);
      IcebergFilter filter =
          new IcebergFilter(
              ((BeamCalcRel) beamRelNode).getProgram().split().right, ImmutableBitSet.of(0, 1));

      assertThat("Query: '" + sql + "'", filter.getNotSupported().isEmpty() == query.getRight());
    }

    // Verify pushableColumns gating on normalized SEARCH(Sarg) predicates.
    ImmutableList<Pair<String, Boolean>> searchQueries =
        ImmutableList.of(
            Pair.of("select * from TEST where id in (1, 2) or unused1>100", true),
            Pair.of("select * from TEST where name in ('a', 'b') or id=2", false));
    for (Pair<String, Boolean> query : searchQueries) {
      String sql = query.getLeft();
      BeamCalcRel calcRel = (BeamCalcRel) sqlEnv.parseQuery(sql);
      RexBuilder rexBuilder = calcRel.getCluster().getRexBuilder();
      RexSimplify simplify =
          new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, RexUtil.EXECUTOR);
      List<RexNode> predicates = calcRel.getProgram().normalize(rexBuilder, simplify).split().right;
      assertTrue(
          "Expected SEARCH(Sarg) node for query '" + sql + "', got: " + predicates,
          predicates.stream().anyMatch(IcebergFilterTest::containsSearchNode));
      IcebergFilter filter = new IcebergFilter(predicates, ImmutableBitSet.of(0, 1));
      assertThat("Query: '" + sql + "'", filter.getNotSupported().isEmpty() == query.getRight());
    }
  }

  @Test
  public void testSearchSargGuardsAndNullableConversion() {
    Schema nullableSchema =
        Schema.builder()
            .addNullableInt32Field("id")
            .addNullableStringField("name")
            .addNullableBooleanField("b")
            .build();
    org.apache.iceberg.Schema icebergSchema =
        IcebergUtils.beamSchemaToIcebergSchema(nullableSchema);

    RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
    RexBuilder rexBuilder = new RexBuilder(typeFactory);
    RelDataType nullableInt =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.INTEGER), true);
    RelDataType nullableVarchar =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.VARCHAR), true);
    RelDataType nullableBool =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
    RexNode idRef = rexBuilder.makeInputRef(nullableInt, 0);
    RexNode nameRef = rexBuilder.makeInputRef(nullableVarchar, 1);

    NlsString valA = rexBuilder.makeLiteral("a").getValueAs(NlsString.class);
    NlsString valB = rexBuilder.makeLiteral("b").getValueAs(NlsString.class);
    RelDataType nullableChar =
        typeFactory.createTypeWithNullability(rexBuilder.makeLiteral("a").getType(), true);

    // 1. Point-set Sarg with nullAs == TRUE (name IN ('a', 'b') OR name IS NULL) -> supported.
    Sarg<NlsString> pointsWithNull =
        Sarg.of(
            RexUnknownAs.TRUE,
            ImmutableRangeSet.<NlsString>builder()
                .add(Range.singleton(valA))
                .add(Range.singleton(valB))
                .build());
    RexNode pointsWithNullCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(pointsWithNull, nullableChar));
    IcebergFilter pointsWithNullFilter =
        new IcebergFilter(Collections.singletonList(pointsWithNullCall));
    assertTrue(pointsWithNullFilter.getNotSupported().isEmpty());
    Map<String, Object> readConfig = new HashMap<>();
    IcebergTable.putFilter(readConfig, nullableSchema, pointsWithNullFilter);
    Expression pointsWithNullExpr =
        FilterUtils.convert((String) readConfig.get("filter"), icebergSchema);
    assertThat(pointsWithNullExpr.op(), equalTo(Expression.Operation.OR));
    assertThat(
        pointsWithNullExpr.toString().toLowerCase(), containsString("is_null(ref(name=\"name\"))"));
    assertThat(
        pointsWithNullExpr.toString().toLowerCase(),
        containsString("ref(name=\"name\") in (\"a\", \"b\")"));
    Evaluator pointsWithNullEval = new Evaluator(icebergSchema.asStruct(), pointsWithNullExpr);
    assertTrue(pointsWithNullEval.eval(structLike(1, null, true)));
    assertTrue(pointsWithNullEval.eval(structLike(1, "a", true)));
    assertFalse(pointsWithNullEval.eval(structLike(1, "c", true)));

    // 2. Complemented point-set Sarg (name NOT IN ('a', 'b')) -> supported.
    Sarg<NlsString> complementedPoints =
        Sarg.of(
            RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<NlsString>builder()
                .add(Range.singleton(valA))
                .add(Range.singleton(valB))
                .build()
                .complement());
    RexNode complementedCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(complementedPoints, nullableChar));
    IcebergFilter complementedFilter =
        new IcebergFilter(Collections.singletonList(complementedCall));
    assertTrue(complementedFilter.getNotSupported().isEmpty());
    readConfig.clear();
    IcebergTable.putFilter(readConfig, nullableSchema, complementedFilter);
    Expression complementedExpr =
        FilterUtils.convert((String) readConfig.get("filter"), icebergSchema);
    assertThat(complementedExpr.op(), equalTo(Expression.Operation.AND));
    assertThat(
        complementedExpr.toString().toLowerCase(), containsString("not_null(ref(name=\"name\"))"));
    assertThat(
        complementedExpr.toString().toLowerCase(),
        containsString("ref(name=\"name\") not in (\"a\", \"b\")"));
    Evaluator complementedEval = new Evaluator(icebergSchema.asStruct(), complementedExpr);
    assertFalse(complementedEval.eval(structLike(1, null, true)));
    assertFalse(complementedEval.eval(structLike(1, "a", true)));
    assertTrue(complementedEval.eval(structLike(1, "c", true)));

    // 2b. Empty-range Sarg with nullAs == TRUE unparses to invalid "IS NULL OR IN ()" ->
    // unsupported.
    RexNode nullOnlyCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(RexUnknownAs.TRUE, ImmutableRangeSet.<NlsString>of()), nullableChar));
    assertFalse(
        new IcebergFilter(Collections.singletonList(nullOnlyCall)).getNotSupported().isEmpty());

    // 2c. Complemented point-set Sarg with nullAs == TRUE (name NOT IN ('a', 'b') OR name IS NULL).
    Sarg<NlsString> complementedWithNull =
        Sarg.of(
            RexUnknownAs.TRUE,
            ImmutableRangeSet.<NlsString>builder()
                .add(Range.singleton(valA))
                .add(Range.singleton(valB))
                .build()
                .complement());
    RexNode complementedWithNullCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(complementedWithNull, nullableChar));
    IcebergFilter complementedWithNullFilter =
        new IcebergFilter(Collections.singletonList(complementedWithNullCall));
    assertTrue(complementedWithNullFilter.getNotSupported().isEmpty());
    readConfig.clear();
    IcebergTable.putFilter(readConfig, nullableSchema, complementedWithNullFilter);
    Expression complementedWithNullExpr =
        FilterUtils.convert((String) readConfig.get("filter"), icebergSchema);
    assertThat(complementedWithNullExpr.op(), equalTo(Expression.Operation.OR));
    assertThat(
        complementedWithNullExpr.toString().toLowerCase(),
        containsString("is_null(ref(name=\"name\"))"));
    assertThat(
        complementedWithNullExpr.toString().toLowerCase(),
        containsString("ref(name=\"name\") not in (\"a\", \"b\")"));
    Evaluator complementedWithNullEval =
        new Evaluator(icebergSchema.asStruct(), complementedWithNullExpr);
    assertTrue(complementedWithNullEval.eval(structLike(1, null, true)));
    assertFalse(complementedWithNullEval.eval(structLike(1, "a", true)));
    assertTrue(complementedWithNullEval.eval(structLike(1, "c", true)));

    // 2d. Single-point and single-complemented-point Sargs (= / <>).
    RexNode singlePointCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.of(Range.singleton(valA))),
                nullableChar));
    IcebergFilter singlePointFilter = new IcebergFilter(Collections.singletonList(singlePointCall));
    assertTrue(singlePointFilter.getNotSupported().isEmpty());
    readConfig.clear();
    IcebergTable.putFilter(readConfig, nullableSchema, singlePointFilter);
    Expression singlePointExpr =
        FilterUtils.convert((String) readConfig.get("filter"), icebergSchema);
    assertThat(singlePointExpr.op(), equalTo(Expression.Operation.EQ));

    RexNode singleComplementCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            nameRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(
                    RexUnknownAs.UNKNOWN, ImmutableRangeSet.of(Range.singleton(valA)).complement()),
                nullableChar));
    IcebergFilter singleComplementFilter =
        new IcebergFilter(Collections.singletonList(singleComplementCall));
    assertTrue(singleComplementFilter.getNotSupported().isEmpty());
    readConfig.clear();
    IcebergTable.putFilter(readConfig, nullableSchema, singleComplementFilter);
    Expression singleComplementExpr =
        FilterUtils.convert((String) readConfig.get("filter"), icebergSchema);
    assertThat(singleComplementExpr.op(), equalTo(Expression.Operation.AND));
    assertThat(
        singleComplementExpr.toString().toLowerCase(),
        containsString("ref(name=\"name\") != \"a\""));

    // 3. Degenerate empty-range and all-range Sargs with nullAs == UNKNOWN -> unsupported.
    RexNode emptyUnknown =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            idRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.<BigDecimal>of()), nullableInt));
    assertFalse(
        new IcebergFilter(Collections.singletonList(emptyUnknown)).getNotSupported().isEmpty());

    RexNode allUnknown =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            idRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.<BigDecimal>of(Range.all())),
                nullableInt));
    assertFalse(
        new IcebergFilter(Collections.singletonList(allUnknown)).getNotSupported().isEmpty());

    // 4. Sarg with nullAs == FALSE -> unsupported.
    Sarg<BigDecimal> pointsNullFalse =
        Sarg.of(RexUnknownAs.FALSE, ImmutableRangeSet.of(Range.singleton(BigDecimal.ONE)));
    RexNode nullFalseCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            idRef,
            rexBuilder.makeSearchArgumentLiteral(pointsNullFalse, nullableInt));
    assertFalse(
        new IcebergFilter(Collections.singletonList(nullFalseCall)).getNotSupported().isEmpty());

    // 5. Non-point range Sarg (e.g. BETWEEN 100 AND 200) -> unsupported.
    Sarg<BigDecimal> closedRange =
        Sarg.of(
            RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.of(Range.closed(BigDecimal.valueOf(100), BigDecimal.valueOf(200))));
    RexNode rangeCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            idRef,
            rexBuilder.makeSearchArgumentLiteral(closedRange, nullableInt));
    assertFalse(
        new IcebergFilter(Collections.singletonList(rangeCall)).getNotSupported().isEmpty());

    // 6. Non-RexInputRef target ((id > 5) IN (TRUE, FALSE)) -> unsupported.
    RexNode comparison =
        rexBuilder.makeCall(
            SqlStdOperatorTable.GREATER_THAN,
            idRef,
            rexBuilder.makeExactLiteral(BigDecimal.valueOf(5)));
    Sarg<Boolean> boolPoints =
        Sarg.of(
            RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<Boolean>builder()
                .add(Range.singleton(true))
                .add(Range.singleton(false))
                .build());
    RexNode nonRefTarget =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            comparison,
            rexBuilder.makeSearchArgumentLiteral(boolPoints, nullableBool));
    assertFalse(
        new IcebergFilter(Collections.singletonList(nonRefTarget)).getNotSupported().isEmpty());

    // 7. SEARCH nested inside a non-logical operator (e.g. IS_NULL(SEARCH(...)) or comparison) ->
    // unsupported.
    RexNode isNullOfSearch = rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, pointsWithNullCall);
    assertFalse(
        new IcebergFilter(Collections.singletonList(isNullOfSearch)).getNotSupported().isEmpty());
    RexNode cmpOfSearch =
        rexBuilder.makeCall(
            SqlStdOperatorTable.GREATER_THAN, pointsWithNullCall, rexBuilder.makeLiteral(false));
    assertFalse(
        new IcebergFilter(Collections.singletonList(cmpOfSearch)).getNotSupported().isEmpty());

    // 8. SEARCH nested inside AND/OR beneath a non-logical operator -> unsupported.
    RexNode nestedOrUnderIsNull =
        rexBuilder.makeCall(
            SqlStdOperatorTable.IS_NULL,
            rexBuilder.makeCall(SqlStdOperatorTable.OR, pointsWithNullCall, comparison));
    assertFalse(
        new IcebergFilter(Collections.singletonList(nestedOrUnderIsNull))
            .getNotSupported()
            .isEmpty());

    // 9. Malformed SEARCH with non-Sarg literal operand -> unsupported (no AssertionError).
    RexNode nonSargLiteral =
        rexBuilder.makeCall(
            typeFactory.createSqlType(SqlTypeName.BOOLEAN),
            SqlStdOperatorTable.SEARCH,
            ImmutableList.of(nameRef, rexBuilder.makeLiteral(true)));
    assertFalse(
        new IcebergFilter(Collections.singletonList(nonSargLiteral)).getNotSupported().isEmpty());

    // 10. SEARCH on unsupported column types (VARBINARY, TINYINT, SMALLINT, DECIMAL,
    // TIMESTAMP_WITH_LOCAL_TIME_ZONE) -> unsupported.
    RelDataType varbinaryType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.VARBINARY), true);
    RexNode binaryRef = rexBuilder.makeInputRef(varbinaryType, 0);
    Sarg<ByteString> binarySarg =
        Sarg.of(
            RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<ByteString>builder()
                .add(Range.singleton(new ByteString(new byte[] {0x01})))
                .add(Range.singleton(new ByteString(new byte[] {0x02})))
                .build());
    RexNode binarySearchCall =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            binaryRef,
            rexBuilder.makeSearchArgumentLiteral(binarySarg, varbinaryType));
    assertFalse(
        new IcebergFilter(Collections.singletonList(binarySearchCall)).getNotSupported().isEmpty());

    Sarg<BigDecimal> intPointsSarg =
        Sarg.of(
            RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<BigDecimal>builder()
                .add(Range.singleton(BigDecimal.ONE))
                .add(Range.singleton(BigDecimal.valueOf(2)))
                .build());
    for (SqlTypeName unsupportedNumType :
        ImmutableList.of(SqlTypeName.TINYINT, SqlTypeName.SMALLINT, SqlTypeName.DECIMAL)) {
      RelDataType sqlType =
          unsupportedNumType == SqlTypeName.DECIMAL
              ? typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2)
              : typeFactory.createSqlType(unsupportedNumType);
      RexNode unsupportedRef = rexBuilder.makeInputRef(sqlType, 0);
      RexNode unsupportedSearch =
          rexBuilder.makeCall(
              SqlStdOperatorTable.SEARCH,
              unsupportedRef,
              rexBuilder.makeSearchArgumentLiteral(intPointsSarg, sqlType));
      assertFalse(
          "Expected SEARCH on " + unsupportedNumType + " to be unsupported",
          new IcebergFilter(Collections.singletonList(unsupportedSearch))
              .getNotSupported()
              .isEmpty());
    }

    RelDataType tsLtzType = typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    RexNode tsLtzRef = rexBuilder.makeInputRef(tsLtzType, 0);
    RexNode tsLtzSearch =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            tsLtzRef,
            rexBuilder.makeSearchArgumentLiteral(
                Sarg.of(
                    RexUnknownAs.UNKNOWN,
                    ImmutableRangeSet.<TimestampString>builder()
                        .add(Range.singleton(new TimestampString(2026, 1, 2, 10, 30, 0)))
                        .add(Range.singleton(new TimestampString(2026, 1, 3, 10, 30, 0)))
                        .build()),
                tsLtzType));
    assertFalse(
        new IcebergFilter(Collections.singletonList(tsLtzSearch)).getNotSupported().isEmpty());

    // 11. SEARCH with mismatched/widened or unsupported Sarg element type -> unsupported.
    RelDataType bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    RelDataType doubleType = typeFactory.createSqlType(SqlTypeName.DOUBLE);
    RexNode widenedBigintSearch =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH,
            idRef,
            rexBuilder.makeSearchArgumentLiteral(intPointsSarg, bigintType));
    assertFalse(
        new IcebergFilter(Collections.singletonList(widenedBigintSearch))
            .getNotSupported()
            .isEmpty());
    RexNode doubleSargLiteral =
        ((RexCall)
                rexBuilder.makeIn(
                    rexBuilder.makeInputRef(doubleType, 0),
                    ImmutableList.of(
                        rexBuilder.makeLiteral(1.5d, doubleType),
                        rexBuilder.makeLiteral(2.5d, doubleType))))
            .getOperands()
            .get(1);
    RexNode widenedDoubleSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, idRef, doubleSargLiteral);
    assertFalse(
        new IcebergFilter(Collections.singletonList(widenedDoubleSearch))
            .getNotSupported()
            .isEmpty());
    RexNode tsRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIMESTAMP), 0);
    RexNode tsColWithLtzSarg =
        rexBuilder.makeCall(
            SqlStdOperatorTable.SEARCH, tsRef, ((RexCall) tsLtzSearch).getOperands().get(1));
    assertFalse(
        new IcebergFilter(Collections.singletonList(tsColWithLtzSarg)).getNotSupported().isEmpty());
  }

  @Test
  public void testNonStringSearchSargRoundTrip() {
    Schema typedSchema =
        Schema.builder()
            .addBooleanField("b")
            .addInt32Field("i")
            .addInt64Field("l")
            .addFloatField("f")
            .addFloatField("r")
            .addDoubleField("d")
            .addLogicalTypeField("dt", SqlTypes.DATE)
            .addLogicalTypeField("tm", SqlTypes.TIME)
            .addDateTimeField("ts")
            .build();
    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(typedSchema);

    RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
    RexBuilder rexBuilder = new RexBuilder(typeFactory);

    Object[] matchingRow =
        new Object[] {
          true,
          10,
          100L,
          1.5f,
          1.25f,
          2.5d,
          DateTimeUtil.daysFromDate(LocalDate.of(2026, 1, 2)),
          DateTimeUtil.microsFromTime(LocalTime.of(10, 30, 0)),
          DateTimeUtil.microsFromTimestamp(LocalDateTime.of(2026, 1, 2, 10, 30, 0))
        };
    Object[] nonMatchingRow =
        new Object[] {
          false,
          99,
          999L,
          9.5f,
          9.25f,
          9.5d,
          DateTimeUtil.daysFromDate(LocalDate.of(2026, 12, 31)),
          DateTimeUtil.microsFromTime(LocalTime.of(23, 59, 0)),
          DateTimeUtil.microsFromTimestamp(LocalDateTime.of(2026, 12, 31, 23, 59, 0))
        };

    RelDataType floatType = typeFactory.createSqlType(SqlTypeName.FLOAT);
    RelDataType realType = typeFactory.createSqlType(SqlTypeName.REAL);
    RelDataType doubleType = typeFactory.createSqlType(SqlTypeName.DOUBLE);

    ImmutableList<RexNode> searchPredicates =
        ImmutableList.of(
            rexBuilder.makeCall(
                SqlStdOperatorTable.SEARCH,
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.BOOLEAN), 0),
                rexBuilder.makeSearchArgumentLiteral(
                    Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.of(Range.singleton(true))),
                    typeFactory.createSqlType(SqlTypeName.BOOLEAN))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.INTEGER), 1),
                ImmutableList.of(
                    rexBuilder.makeExactLiteral(BigDecimal.valueOf(10)),
                    rexBuilder.makeExactLiteral(BigDecimal.valueOf(20)))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.BIGINT), 2),
                ImmutableList.of(
                    rexBuilder.makeBigintLiteral(BigDecimal.valueOf(100)),
                    rexBuilder.makeBigintLiteral(BigDecimal.valueOf(200)))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(floatType, 3),
                ImmutableList.of(
                    rexBuilder.makeLiteral(1.5d, floatType),
                    rexBuilder.makeLiteral(3.5d, floatType))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(realType, 4),
                ImmutableList.of(
                    rexBuilder.makeLiteral(1.25d, realType),
                    rexBuilder.makeLiteral(3.25d, realType))),
            rexBuilder.makeCall(
                SqlStdOperatorTable.SEARCH,
                rexBuilder.makeInputRef(floatType, 3),
                ((RexCall)
                        rexBuilder.makeIn(
                            rexBuilder.makeInputRef(realType, 4),
                            ImmutableList.of(
                                rexBuilder.makeLiteral(1.5d, realType),
                                rexBuilder.makeLiteral(3.5d, realType))))
                    .getOperands()
                    .get(1)),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(doubleType, 5),
                ImmutableList.of(
                    rexBuilder.makeLiteral(2.5d, doubleType),
                    rexBuilder.makeLiteral(4.5d, doubleType))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.DATE), 6),
                ImmutableList.of(
                    rexBuilder.makeDateLiteral(new DateString(2026, 1, 2)),
                    rexBuilder.makeDateLiteral(new DateString(2026, 1, 3)))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIME), 7),
                ImmutableList.of(
                    rexBuilder.makeTimeLiteral(new TimeString(10, 30, 0), 0),
                    rexBuilder.makeTimeLiteral(new TimeString(11, 30, 0), 0))),
            rexBuilder.makeIn(
                rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIMESTAMP), 8),
                ImmutableList.of(
                    rexBuilder.makeTimestampLiteral(new TimestampString(2026, 1, 2, 10, 30, 0), 0),
                    rexBuilder.makeTimestampLiteral(
                        new TimestampString(2026, 1, 3, 10, 30, 0), 0))));

    for (RexNode predicate : searchPredicates) {
      assertThat(
          "Expected SEARCH node, got: " + predicate, predicate.getKind(), equalTo(SqlKind.SEARCH));
      IcebergFilter filter = new IcebergFilter(Collections.singletonList(predicate));
      assertTrue("Expected supported predicate: " + predicate, filter.getNotSupported().isEmpty());
      Map<String, Object> readConfig = new HashMap<>();
      IcebergTable.putFilter(readConfig, typedSchema, filter);
      String expr = (String) readConfig.get("filter");
      assertThat(expr, notNullValue());
      Expression converted = FilterUtils.convert(expr, icebergSchema);
      Evaluator evaluator = new Evaluator(icebergSchema.asStruct(), converted);
      assertTrue("Expected match for expr: " + expr, evaluator.eval(structLike(matchingRow)));
      assertFalse(
          "Expected non-match for expr: " + expr, evaluator.eval(structLike(nonMatchingRow)));
    }
  }

  @Test
  public void testStringLiteralRoundTripWithSpecialCharsAndUnicode() {
    Schema stringSchema = Schema.builder().addInt32Field("id").addStringField("name").build();
    TestTableProvider provider = new TestTableProvider();
    Table table =
        Table.builder()
            .name("TEST_STRINGS")
            .comment("string table")
            .schema(stringSchema)
            .properties(
                TableUtils.parseProperties(
                    "{ " + PUSH_DOWN_OPTION + ": \"" + PushDownOptions.NONE + "\" }"))
            .type("test")
            .build();
    provider.createTable(table);
    BeamSqlEnv env =
        BeamSqlEnv.builder(provider).setPipelineOptions(PipelineOptionsFactory.create()).build();

    String sql =
        "select * from TEST_STRINGS where name in ('José', 'Anne', 'O''Brien', 'a\\b', 'a\"b', '日本語') "
            + "or id > 10";
    BeamRelNode beamRelNode = env.parseQuery(sql);
    assertThat(beamRelNode, instanceOf(BeamCalcRel.class));
    BeamCalcRel calcRel = (BeamCalcRel) beamRelNode;
    RexBuilder rexBuilder = calcRel.getCluster().getRexBuilder();
    RexSimplify simplify = new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, RexUtil.EXECUTOR);
    List<RexNode> predicates = calcRel.getProgram().normalize(rexBuilder, simplify).split().right;
    assertTrue(
        "Expected SEARCH(Sarg) node in normalized predicates, got: " + predicates,
        predicates.stream().anyMatch(IcebergFilterTest::containsSearchNode));
    IcebergFilter filter = new IcebergFilter(predicates);
    assertTrue(filter.getNotSupported().isEmpty());

    Map<String, Object> readConfig = new HashMap<>();
    IcebergTable.putFilter(readConfig, stringSchema, filter);
    String expr = (String) readConfig.get("filter");
    assertThat(expr, notNullValue());

    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(stringSchema);
    Expression converted = FilterUtils.convert(expr, icebergSchema);
    Evaluator evaluator = new Evaluator(icebergSchema.asStruct(), converted);

    for (String matching : ImmutableList.of("José", "Anne", "O'Brien", "a\\b", "a\"b", "日本語")) {
      assertTrue(
          "Expected match for " + matching + " in expr: " + expr,
          evaluator.eval(structLike(1, matching)));
    }
    for (String nonMatching : ImmutableList.of("Jose", "Jos\\u00E9", "Other")) {
      assertFalse(
          "Expected non-match for " + nonMatching + " in expr: " + expr,
          evaluator.eval(structLike(1, nonMatching)));
    }
  }

  private static StructLike structLike(Object... values) {
    return new StructLike() {
      @Override
      public int size() {
        return values.length;
      }

      @Override
      public <T> T get(int pos, Class<T> javaClass) {
        return javaClass.cast(values[pos]);
      }

      @Override
      public <T> void set(int pos, T value) {
        throw new UnsupportedOperationException();
      }
    };
  }

  private static boolean containsSearchNode(RexNode node) {
    if (!(node instanceof RexCall)) {
      return false;
    }
    RexCall call = (RexCall) node;
    return call.getKind() == SqlKind.SEARCH
        || call.getOperands().stream().anyMatch(IcebergFilterTest::containsSearchNode);
  }

  @Test
  public void testNullableColumnSearchSargSqlPushDown() {
    Schema nullableSchema =
        Schema.builder().addInt32Field("id").addNullableStringField("name").build();
    TestTableProvider provider = new TestTableProvider();
    Table table =
        Table.builder()
            .name("TEST_NULLABLE")
            .comment("nullable table")
            .schema(nullableSchema)
            .properties(
                TableUtils.parseProperties(
                    "{ " + PUSH_DOWN_OPTION + ": \"" + PushDownOptions.NONE + "\" }"))
            .type("test")
            .build();
    provider.createTable(table);
    BeamSqlEnv nullableEnv =
        BeamSqlEnv.builder(provider).setPipelineOptions(PipelineOptionsFactory.create()).build();

    BeamRelNode beamRelNode =
        nullableEnv.parseQuery(
            "select * from TEST_NULLABLE where name in ('a', 'b') or name is null");
    assertThat(beamRelNode, instanceOf(BeamCalcRel.class));
    BeamCalcRel calcRel = (BeamCalcRel) beamRelNode;
    RexBuilder rexBuilder = calcRel.getCluster().getRexBuilder();
    RexSimplify simplify = new RexSimplify(rexBuilder, RelOptPredicateList.EMPTY, RexUtil.EXECUTOR);
    RexProgram normalized = calcRel.getProgram().normalize(rexBuilder, simplify);
    List<RexNode> predicates = normalized.split().right;
    assertTrue(
        "Expected Calcite RexSimplify to fold OR(IN, IS NULL) into SqlKind.SEARCH with nullAs == RexUnknownAs.TRUE, got: "
            + predicates,
        predicates.stream().anyMatch(IcebergFilterTest::containsNullableSearchNode));

    IcebergFilter filter = new IcebergFilter(predicates);
    assertTrue(filter.getNotSupported().isEmpty());

    Map<String, Object> readConfig = new HashMap<>();
    IcebergTable.putFilter(readConfig, nullableSchema, filter);
    String expr = (String) readConfig.get("filter");
    assertThat(expr, notNullValue());
    Expression converted =
        FilterUtils.convert(expr, IcebergUtils.beamSchemaToIcebergSchema(nullableSchema));
    assertThat(converted.op(), equalTo(Expression.Operation.OR));
    assertThat(converted.toString().toLowerCase(), containsString("is_null(ref(name=\"name\"))"));
    assertThat(
        converted.toString().toLowerCase(), containsString("ref(name=\"name\") in (\"a\", \"b\")"));
  }

  private static boolean containsNullableSearchNode(RexNode node) {
    if (!(node instanceof RexCall)) {
      return false;
    }
    RexCall call = (RexCall) node;
    if (call.getKind() == SqlKind.SEARCH
        && call.getOperands().size() == 2
        && call.getOperands().get(1) instanceof RexLiteral
        && ((RexLiteral) call.getOperands().get(1)).getTypeName() == SqlTypeName.SARG) {
      Sarg<?> sarg = ((RexLiteral) call.getOperands().get(1)).getValueAs(Sarg.class);
      if (sarg != null && sarg.nullAs == RexUnknownAs.TRUE) {
        return true;
      }
    }
    return call.getOperands().stream().anyMatch(IcebergFilterTest::containsNullableSearchNode);
  }

  private static Table getTable(String name, PushDownOptions options) {
    return Table.builder()
        .name(name)
        .comment(name + " table")
        .schema(BASIC_SCHEMA)
        .properties(
            TableUtils.parseProperties(
                "{ " + PUSH_DOWN_OPTION + ": " + "\"" + options.toString() + "\" }"))
        .type("test")
        .build();
  }

  private static Row row(Schema schema, Object... objects) {
    return Row.withSchema(schema).addValues(objects).build();
  }
}
