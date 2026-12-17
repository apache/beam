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
package org.apache.beam.sdk.extensions.sql.impl;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.lang.reflect.Type;
import java.sql.DatabaseMetaData;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.beam.sdk.extensions.sql.impl.parser.SqlCallProcedure;
import org.apache.beam.sdk.extensions.sql.impl.rel.BeamEnumerableConverter;
import org.apache.beam.sdk.extensions.sql.impl.utils.CalciteUtils;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.avatica.ColumnMetaData;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.avatica.Meta;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.linq4j.Linq4j;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.prepare.CalcitePrepareImpl;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataType;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParseException;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParser;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParserImplFactory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.Pair;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Calcite's statement preparation, extended to return a {@code CALL} statement's output rows as a
 * JDBC result set. Calcite runs {@code CALL} like any other DDL statement, which returns no rows.
 *
 * <p>Like other DDL, the procedure runs when the statement is prepared, so executing a prepared
 * {@code CALL} again returns the rows from that one run.
 */
class BeamCalcitePrepare extends CalcitePrepareImpl {

  @Override
  public <T> CalciteSignature<T> prepareSql(
      Context context, Query<T> query, Type elementType, long maxRowCount) {
    @Nullable String sql = query.sql;
    @Nullable SqlNode node = sql == null ? null : parseStatement(context, sql);
    if (sql == null || !(node instanceof SqlCallProcedure)) {
      return super.prepareSql(context, query, elementType, maxRowCount);
    }
    Pair<Schema, List<Row>> output = ((SqlCallProcedure) node).call(context);
    return resultSignature(context, sql, output.left, output.right);
  }

  /** Parses the statement the way Calcite does, or returns null to let Calcite report the error. */
  private @Nullable SqlNode parseStatement(Context context, String sql) {
    CalciteConnectionConfig config = context.config();
    SqlParser.Config parserConfig =
        parserConfig()
            .withQuotedCasing(config.quotedCasing())
            .withUnquotedCasing(config.unquotedCasing())
            .withQuoting(config.quoting())
            .withConformance(config.conformance())
            .withCaseSensitive(config.caseSensitive());
    @Nullable SqlParserImplFactory parserFactory =
        config.parserFactory(SqlParserImplFactory.class, null);
    if (parserFactory != null) {
      parserConfig = parserConfig.withParserFactory(parserFactory);
    }
    try {
      return createParser(sql, parserConfig).parseStmt();
    } catch (SqlParseException e) {
      return null;
    }
  }

  private static <T> CalciteSignature<T> resultSignature(
      Context context, String sql, Schema schema, List<Row> rows) {
    if (schema.getFieldCount() == 0) {
      // Nothing to return, so behave like any other DDL statement.
      return new CalciteSignature<>(
          sql,
          ImmutableList.of(),
          ImmutableMap.of(),
          null,
          ImmutableList.of(),
          Meta.CursorFactory.OBJECT,
          null,
          ImmutableList.of(),
          -1,
          null,
          Meta.StatementType.OTHER_DDL);
    }
    JavaTypeFactory typeFactory = context.getTypeFactory();
    RelDataType rowType = CalciteUtils.toCalciteRowType(schema, typeFactory);
    @SuppressWarnings("unchecked")
    List<T> values =
        (List<T>)
            rows.stream().map(BeamEnumerableConverter::rowToAvatica).collect(Collectors.toList());
    return new CalciteSignature<>(
        sql,
        ImmutableList.of(),
        ImmutableMap.of(),
        rowType,
        columns(typeFactory, rowType),
        Meta.CursorFactory.ARRAY,
        context.getRootSchema(),
        ImmutableList.of(),
        -1,
        dataContext -> Linq4j.asEnumerable(values),
        Meta.StatementType.SELECT);
  }

  private static List<ColumnMetaData> columns(JavaTypeFactory typeFactory, RelDataType rowType) {
    List<ColumnMetaData> columns = new ArrayList<>();
    for (RelDataTypeField field : rowType.getFieldList()) {
      columns.add(column(typeFactory, field.getIndex(), field.getName(), field.getType()));
    }
    return columns;
  }

  // Adapted from CalcitePrepareImpl#metaData, which is private.
  private static ColumnMetaData column(
      JavaTypeFactory typeFactory, int ordinal, String name, RelDataType type) {
    ColumnMetaData.AvaticaType avaticaType = avaticaType(typeFactory, type);
    return new ColumnMetaData(
        ordinal,
        false,
        true,
        false,
        false,
        type.isNullable() ? DatabaseMetaData.columnNullable : DatabaseMetaData.columnNoNulls,
        true,
        type.getPrecision(),
        name,
        name,
        // JDBC uses "" for a schema, table, or catalog name that doesn't apply.
        "",
        type.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED ? 0 : type.getPrecision(),
        type.getScale() == RelDataType.SCALE_NOT_SPECIFIED ? 0 : type.getScale(),
        "",
        "",
        avaticaType,
        true,
        false,
        false,
        avaticaType.columnClassName());
  }

  // Adapted from CalcitePrepareImpl#avaticaType, which is private.
  private static ColumnMetaData.AvaticaType avaticaType(
      JavaTypeFactory typeFactory, RelDataType type) {
    SqlTypeName sqlTypeName = type.getSqlTypeName();
    @Nullable RelDataType componentType = type.getComponentType();
    if (componentType != null) {
      return ColumnMetaData.array(
          avaticaType(typeFactory, componentType),
          type.toString(),
          ColumnMetaData.Rep.of(typeFactory.getJavaClass(componentType)));
    }
    if (sqlTypeName == SqlTypeName.ROW) {
      return ColumnMetaData.struct(columns(typeFactory, type));
    }
    String typeName = sqlTypeName == SqlTypeName.MAP ? type.toString() : sqlTypeName.getName();
    return ColumnMetaData.scalar(
        sqlTypeName.getJdbcOrdinal(),
        typeName,
        ColumnMetaData.Rep.of(typeFactory.getJavaClass(type)));
  }
}
