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
package org.apache.beam.sdk.extensions.sql.impl.parser;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.Static.RESOURCE;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.beam.sdk.extensions.sql.impl.CatalogManagerSchema;
import org.apache.beam.sdk.extensions.sql.impl.utils.CalciteUtils;
import org.apache.beam.sdk.extensions.sql.meta.catalog.Catalog;
import org.apache.beam.sdk.extensions.sql.meta.catalog.Procedure;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.jdbc.CalcitePrepare;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.jdbc.CalciteSchema;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlCall;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlOperator;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlUnknownLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlUtil;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlWriter;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.DateString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.Pair;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.TimestampString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * A {@code CALL} statement invoking a stored {@link Procedure}:
 *
 * <pre>{@code
 * CALL [[catalog_name.]namespace.]procedure_name(arg1, arg2, ...)
 * CALL [[catalog_name.]namespace.]procedure_name(param2 => arg2, param1 => arg1, ...)
 * }</pre>
 *
 * <p>Arguments are passed either by position or by name, and procedure names resolve
 * case-insensitively. Procedures are provided by the target {@link Catalog} via {@link
 * Catalog#loadProcedure}, which receives the namespace and decides which namespaces hold its
 * procedures, as catalogs do in Spark and Flink. Iceberg's, for example, live in {@code system}.
 *
 * <p>Like other DDL, the statement runs when it's executed, at submission time, and never inside a
 * pipeline. See {@link Procedure#execute}.
 */
public class SqlCallProcedure extends SqlCall implements BeamSqlParser.ExecutableStatement {
  private static final SqlOperator OPERATOR = new SqlSpecialOperator("CALL", SqlKind.OTHER_DDL);

  private final SqlIdentifier procedureName;
  private final List<SqlNode> args;

  public SqlCallProcedure(SqlParserPos pos, SqlIdentifier procedureName, List<SqlNode> args) {
    super(pos);
    this.procedureName = procedureName;
    this.args = ImmutableList.copyOf(args);
  }

  @Override
  public SqlOperator getOperator() {
    return OPERATOR;
  }

  @Override
  public List<SqlNode> getOperandList() {
    return ImmutableList.<SqlNode>builder().add(procedureName).addAll(args).build();
  }

  @Override
  public void unparse(SqlWriter writer, int leftPrec, int rightPrec) {
    writer.keyword("CALL");
    procedureName.unparse(writer, leftPrec, rightPrec);
    SqlWriter.Frame frame = writer.startList(SqlWriter.FrameTypeEnum.FUN_CALL, "(", ")");
    for (SqlNode arg : args) {
      writer.sep(",");
      if (arg.getKind() == SqlKind.ARGUMENT_ASSIGNMENT) {
        SqlCall assignment = (SqlCall) arg;
        assignment.operand(1).unparse(writer, 0, 0);
        writer.keyword("=>");
        assignment.operand(0).unparse(writer, 0, 0);
      } else {
        arg.unparse(writer, 0, 0);
      }
    }
    writer.endList(frame);
  }

  @Override
  public void execute(CalcitePrepare.Context context) {
    call(context);
  }

  /** Runs the procedure and returns its output schema and rows. */
  public Pair<Schema, List<Row>> call(CalcitePrepare.Context context) {
    // [[catalog_name.]namespace.]procedure_name
    List<String> path = procedureName.names;
    if (path.size() > 3) {
      throw invalidProcedureNameException();
    }
    String procName = path.get(path.size() - 1);
    @Nullable String namespace = path.size() >= 2 ? path.get(path.size() - 2) : null;
    @Nullable String catalogName = path.size() == 3 ? path.get(0) : null;

    CatalogManagerSchema catalogManagerSchema = catalogManagerSchema(context, procName);
    Catalog catalog = resolveCatalog(catalogManagerSchema, catalogName);

    // Procedure resolution is case-insensitive
    String lookupName = procName.toLowerCase(Locale.ROOT);
    @Nullable Procedure procedure = catalog.loadProcedure(namespace, lookupName);
    if (procedure == null) {
      throw SqlUtil.newContextException(
          procedureName.getParserPosition(),
          RESOURCE.internal(
              String.format(
                  "Procedure '%s' not found in catalog '%s' (type '%s').",
                  namespace == null ? lookupName : namespace + "." + lookupName,
                  catalog.name(),
                  catalog.type())));
    }

    // Use Beam's class loader, as queries over JDBC do (see BeamEnumerableConverter#toEnumerable),
    // so the pipeline options, and any pipeline the procedure runs, can find Beam's classes.
    ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();
    List<Row> rows;
    try {
      Thread.currentThread().setContextClassLoader(SqlCallProcedure.class.getClassLoader());
      rows = procedure.execute(bindArguments(procedure), catalogManagerSchema.pipelineOptions());
    } finally {
      Thread.currentThread().setContextClassLoader(originalClassLoader);
    }
    Schema outputSchema = procedure.outputSchema();
    for (Row row : rows) {
      checkState(
          row.getSchema().equals(outputSchema),
          "Procedure '%s' returned a row that doesn't match its output schema. "
              + "Expected %s, but got %s.",
          procedure.name(),
          outputSchema,
          row.getSchema());
    }
    return Pair.of(outputSchema, rows);
  }

  private CatalogManagerSchema catalogManagerSchema(
      CalcitePrepare.Context context, String procName) {
    final Pair<CalciteSchema, String> pair =
        SqlDdlNodes.schema(
            context, true, new SqlIdentifier(procName, procedureName.getParserPosition()));
    org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.Schema schema =
        pair.left.schema;
    if (!(schema instanceof CatalogManagerSchema)) {
      throw SqlUtil.newContextException(
          procedureName.getParserPosition(),
          RESOURCE.internal(
              "Attempting to execute 'CALL' with unexpected Calcite Schema of type "
                  + schema.getClass()));
    }
    return (CatalogManagerSchema) schema;
  }

  /** Resolves the target {@link Catalog}, defaulting to the currently active one. */
  private Catalog resolveCatalog(
      CatalogManagerSchema catalogManagerSchema, @Nullable String catalogName) {
    if (catalogName == null) {
      return catalogManagerSchema.getCurrentCatalogSchema().getCatalog();
    }
    for (Catalog catalog : catalogManagerSchema.catalogs()) {
      if (catalog.name().equals(catalogName)) {
        return catalog;
      }
    }
    throw SqlUtil.newContextException(
        procedureName.getParserPosition(),
        RESOURCE.internal(String.format("Catalog '%s' not found.", catalogName)));
  }

  private RuntimeException invalidProcedureNameException() {
    return SqlUtil.newContextException(
        procedureName.getParserPosition(),
        RESOURCE.internal(
            String.format(
                "Invalid procedure name '%s': expected 'procedure_name', "
                    + "'namespace.procedure_name', or 'catalog.namespace.procedure_name'.",
                String.join(".", procedureName.names))));
  }

  /**
   * Validates the arguments against the procedure's declared parameters and binds them to a {@link
   * Row} over {@link Procedure#parameters()}.
   */
  private Row bindArguments(Procedure procedure) {
    Schema parameters = procedure.parameters();
    String procName = procedure.name();
    int paramCount = parameters.getFieldCount();

    boolean hasNamed = args.stream().anyMatch(a -> a.getKind() == SqlKind.ARGUMENT_ASSIGNMENT);
    boolean hasPositional = args.stream().anyMatch(a -> a.getKind() != SqlKind.ARGUMENT_ASSIGNMENT);
    if (hasNamed && hasPositional) {
      throw SqlUtil.newContextException(
          procedureName.getParserPosition(),
          RESOURCE.internal("Mixing named and positional arguments is not supported."));
    }

    // Map of parameter name -> argument value node.
    Map<String, SqlNode> providedArgs = new HashMap<>();
    if (hasNamed) {
      for (SqlNode arg : args) {
        SqlCall assignment = (SqlCall) arg;
        SqlNode value = assignment.operand(0);
        SqlIdentifier nameId = assignment.operand(1);
        // Argument names match parameter names in any case.
        String name =
            parameters.getFieldNames().stream()
                .filter(nameId.getSimple()::equalsIgnoreCase)
                .findFirst()
                .orElse(null);
        if (name == null) {
          throw SqlUtil.newContextException(
              nameId.getParserPosition(),
              RESOURCE.internal(
                  String.format(
                      "Procedure '%s' does not accept an argument named '%s'. "
                          + "Expected parameters: %s",
                      procName, nameId.getSimple(), parameters.getFieldNames())));
        }
        if (providedArgs.put(name, value) != null) {
          throw SqlUtil.newContextException(
              nameId.getParserPosition(),
              RESOURCE.internal(
                  String.format(
                      "Duplicate argument name '%s' in call to procedure '%s'.", name, procName)));
        }
      }
    } else {
      if (args.size() > paramCount) {
        throw SqlUtil.newContextException(
            procedureName.getParserPosition(),
            RESOURCE.internal(
                String.format(
                    "Too many arguments for procedure '%s': expected at most %s, got %s.",
                    procName, paramCount, args.size())));
      }
      for (int i = 0; i < args.size(); i++) {
        providedArgs.put(parameters.getField(i).getName(), args.get(i));
      }
    }

    List<String> missingRequired = new ArrayList<>();
    @Nullable Object[] values = new @Nullable Object[paramCount];
    for (int i = 0; i < paramCount; i++) {
      Schema.Field field = parameters.getField(i);
      @Nullable SqlNode valueNode = providedArgs.get(field.getName());
      if (valueNode == null) {
        if (!field.getType().getNullable()) {
          missingRequired.add(field.getName());
        }
        continue;
      }
      if (isNullLiteral(valueNode)) {
        if (!field.getType().getNullable()) {
          throw SqlUtil.newContextException(
              valueNode.getParserPosition(),
              RESOURCE.internal(
                  String.format(
                      "Argument '%s' of procedure '%s' is required and cannot be NULL.",
                      field.getName(), procName)));
        }
        continue;
      }
      values[i] = convertArgument(procName, field.getName(), field.getType(), valueNode);
    }
    if (!missingRequired.isEmpty()) {
      throw SqlUtil.newContextException(
          procedureName.getParserPosition(),
          RESOURCE.internal(
              String.format(
                  "Missing required argument(s) for procedure '%s': %s.",
                  procName, missingRequired)));
    }

    return Row.withSchema(parameters).addValues(Arrays.asList(values)).build();
  }

  /** Whether the node is {@code NULL}, or {@code UNKNOWN} (the NULL boolean). */
  private static boolean isNullLiteral(SqlNode node) {
    return node instanceof SqlLiteral && ((SqlLiteral) node).getValue() == null;
  }

  /** Converts a non-NULL argument to a Java value of the parameter's declared type. */
  private Object convertArgument(String procName, String argName, FieldType type, SqlNode node) {
    switch (type.getTypeName()) {
      case ARRAY:
      case ITERABLE:
        {
          FieldType elementType = checkStateNotNull(type.getCollectionElementType());
          List<@Nullable Object> elements = new ArrayList<>();
          for (SqlNode element :
              constructorOperands(procName, argName, type, node, SqlKind.ARRAY_VALUE_CONSTRUCTOR)) {
            elements.add(convertElement(procName, argName, elementType, element));
          }
          return elements;
        }
      case MAP:
        {
          List<SqlNode> entries =
              constructorOperands(procName, argName, type, node, SqlKind.MAP_VALUE_CONSTRUCTOR);
          if (entries.size() % 2 != 0) {
            throw SqlUtil.newContextException(
                node.getParserPosition(),
                RESOURCE.internal(
                    String.format(
                        "Argument '%s' of procedure '%s' expects a MAP with a value for every key.",
                        argName, procName)));
          }
          FieldType keyType = checkStateNotNull(type.getMapKeyType());
          FieldType valueType = checkStateNotNull(type.getMapValueType());
          Map<@Nullable Object, @Nullable Object> map = new LinkedHashMap<>();
          for (int i = 0; i < entries.size(); i += 2) {
            int size = map.size();
            map.put(
                convertElement(procName, argName, keyType, entries.get(i)),
                convertElement(procName, argName, valueType, entries.get(i + 1)));
            if (map.size() == size) {
              throw SqlUtil.newContextException(
                  entries.get(i).getParserPosition(),
                  RESOURCE.internal(
                      String.format(
                          "Argument '%s' of procedure '%s' has a duplicate MAP key %s.",
                          argName, procName, entries.get(i))));
            }
          }
          return map;
        }
      case ROW:
        {
          Schema rowSchema = checkStateNotNull(type.getRowSchema());
          List<SqlNode> fields = constructorOperands(procName, argName, type, node, SqlKind.ROW);
          if (fields.size() != rowSchema.getFieldCount()) {
            throw SqlUtil.newContextException(
                node.getParserPosition(),
                RESOURCE.internal(
                    String.format(
                        "Argument '%s' of procedure '%s' expects a row with %s fields, but got %s.",
                        argName, procName, rowSchema.getFieldCount(), fields.size())));
          }
          List<@Nullable Object> fieldValues = new ArrayList<>();
          for (int i = 0; i < fields.size(); i++) {
            fieldValues.add(
                convertElement(procName, argName, rowSchema.getField(i).getType(), fields.get(i)));
          }
          return Row.withSchema(rowSchema).addValues(fieldValues).build();
        }
      default:
        // A string literal that continues on the next line parses as a chain of literals.
        return convertLiteral(
            procName,
            argName,
            type,
            node.getKind() == SqlKind.LITERAL_CHAIN ? SqlLiteral.unchain(node) : node);
    }
  }

  /** Converts a value nested in an ARRAY, MAP, or ROW argument, which may be NULL. */
  private @Nullable Object convertElement(
      String procName, String argName, FieldType type, SqlNode node) {
    if (isNullLiteral(node)) {
      if (!type.getNullable()) {
        throw SqlUtil.newContextException(
            node.getParserPosition(),
            RESOURCE.internal(
                String.format(
                    "Argument '%s' of procedure '%s' cannot contain NULL values.",
                    argName, procName)));
      }
      return null;
    }
    return convertArgument(procName, argName, type, node);
  }

  /** Returns the operands of an {@code ARRAY[...]}, {@code MAP[...]}, or {@code ROW(...)}. */
  private List<SqlNode> constructorOperands(
      String procName, String argName, FieldType type, SqlNode node, SqlKind constructor) {
    if (node.getKind() != constructor) {
      throw typeMismatchException(procName, argName, type, node);
    }
    return ((SqlCall) node).getOperandList();
  }

  /** Converts a literal argument to a Java value of the parameter's declared type. */
  private Object convertLiteral(String procName, String argName, FieldType type, SqlNode node) {
    if (!(node instanceof SqlLiteral)) {
      throw SqlUtil.newContextException(
          node.getParserPosition(),
          RESOURCE.internal(
              String.format(
                  "Argument '%s' of procedure '%s' must be a literal value.", argName, procName)));
    }
    SqlLiteral literal = (SqlLiteral) node;
    try {
      switch (type.getTypeName()) {
        case STRING:
          checkLiteralType(
              procName, argName, type, literal, literal.getTypeName() == SqlTypeName.CHAR);
          return literal.getValueAs(String.class);
        case BOOLEAN:
          checkLiteralType(
              procName, argName, type, literal, literal.getTypeName() == SqlTypeName.BOOLEAN);
          return literal.getValueAs(Boolean.class);
        case BYTE:
          return exactNumeric(procName, argName, type, literal).byteValueExact();
        case INT16:
          return exactNumeric(procName, argName, type, literal).shortValueExact();
        case INT32:
          return exactNumeric(procName, argName, type, literal).intValueExact();
        case INT64:
          return exactNumeric(procName, argName, type, literal).longValueExact();
        case FLOAT:
          {
            BigDecimal value = numeric(procName, argName, type, literal);
            return inRange(value.floatValue(), value);
          }
        case DOUBLE:
          {
            BigDecimal value = numeric(procName, argName, type, literal);
            return inRange(value.doubleValue(), value);
          }
        case DECIMAL:
          return numeric(procName, argName, type, literal);
        case DATETIME:
          return new Instant(
              dateTimeLiteral(procName, argName, type, literal, SqlTypeName.TIMESTAMP)
                  .getValueAs(TimestampString.class)
                  .getMillisSinceEpoch());
        case LOGICAL_TYPE:
          if (SqlTypes.DATE
              .getIdentifier()
              .equals(checkStateNotNull(type.getLogicalType()).getIdentifier())) {
            return LocalDate.ofEpochDay(
                dateTimeLiteral(procName, argName, type, literal, SqlTypeName.DATE)
                    .getValueAs(DateString.class)
                    .getDaysSinceEpoch());
          }
          break;
        default:
          break;
      }
    } catch (ArithmeticException e) {
      throw typeMismatchException(procName, argName, type, literal);
    }
    throw SqlUtil.newContextException(
        node.getParserPosition(),
        RESOURCE.internal(
            String.format(
                "Parameter '%s' of procedure '%s' has type %s, which is not yet supported "
                    + "for CALL arguments.",
                argName, procName, type.withNullable(true))));
  }

  /**
   * Returns a typed DATE or TIMESTAMP literal. The parser leaves these untyped until validation,
   * which CALL statements don't go through.
   */
  private SqlLiteral dateTimeLiteral(
      String procName, String argName, FieldType type, SqlLiteral literal, SqlTypeName typeName) {
    if (literal instanceof SqlUnknownLiteral
        && ((SqlUnknownLiteral) literal).tag.equalsIgnoreCase(typeName.getName())) {
      return ((SqlUnknownLiteral) literal).resolve(typeName);
    }
    checkLiteralType(procName, argName, type, literal, literal.getTypeName() == typeName);
    return literal;
  }

  private BigDecimal exactNumeric(
      String procName, String argName, FieldType type, SqlLiteral literal) {
    checkLiteralType(
        procName,
        argName,
        type,
        literal,
        literal instanceof SqlNumericLiteral && ((SqlNumericLiteral) literal).isExact());
    return literal.getValueAs(BigDecimal.class);
  }

  private BigDecimal numeric(String procName, String argName, FieldType type, SqlLiteral literal) {
    checkLiteralType(procName, argName, type, literal, literal instanceof SqlNumericLiteral);
    return literal.getValueAs(BigDecimal.class);
  }

  /** Returns the float or double, unless the value overflowed or underflowed to zero. */
  private static <T extends Number> T inRange(T number, BigDecimal value) {
    double converted = number.doubleValue();
    if (Double.isInfinite(converted) || (converted == 0 && value.signum() != 0)) {
      throw new ArithmeticException(value + " is out of range"); // reported as a type mismatch
    }
    return number;
  }

  private void checkLiteralType(
      String procName, String argName, FieldType type, SqlLiteral literal, boolean typeMatches) {
    if (!typeMatches) {
      throw typeMismatchException(procName, argName, type, literal);
    }
  }

  private RuntimeException typeMismatchException(
      String procName, String argName, FieldType type, SqlNode node) {
    return SqlUtil.newContextException(
        node.getParserPosition(),
        RESOURCE.internal(
            String.format(
                "Argument '%s' of procedure '%s' expects type %s, but got: %s",
                argName, procName, CalciteUtils.toSqlTypeName(type), node)));
  }
}
