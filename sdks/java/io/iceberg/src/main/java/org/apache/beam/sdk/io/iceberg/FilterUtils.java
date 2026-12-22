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
package org.apache.beam.sdk.io.iceberg;

import static com.google.common.base.Preconditions.checkArgument;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_TIME;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlBasicCall;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNodeList;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlOperator;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParseException;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParser;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.DateString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.TimeString;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.util.TimestampString;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.NaNUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Utilities that convert between a SQL filter expression and an Iceberg {@link Expression}. Uses
 * Apache Calcite semantics.
 */
@Internal
public class FilterUtils {
  static final Map<SqlKind, Operation> FILTERS =
      ImmutableMap.<SqlKind, Operation>builder()
          .put(SqlKind.IS_NULL, Operation.IS_NULL)
          .put(SqlKind.IS_NOT_NULL, Operation.NOT_NULL)
          .put(SqlKind.LESS_THAN, Operation.LT)
          .put(SqlKind.LESS_THAN_OR_EQUAL, Operation.LT_EQ)
          .put(SqlKind.GREATER_THAN, Operation.GT)
          .put(SqlKind.GREATER_THAN_OR_EQUAL, Operation.GT_EQ)
          .put(SqlKind.EQUALS, Operation.EQ)
          .put(SqlKind.NOT_EQUALS, Operation.NOT_EQ)
          .put(SqlKind.IN, Operation.IN)
          .put(SqlKind.NOT_IN, Operation.NOT_IN)
          .put(SqlKind.AND, Operation.AND)
          .put(SqlKind.OR, Operation.OR)
          .build();

  public static final Set<SqlKind> SUPPORTED_OPS = FILTERS.keySet();

  /**
   * Parses a SQL filter expression string and returns a set of all field names referenced within
   * it.
   */
  static Set<String> getReferencedFieldNames(@Nullable String filter) {
    if (filter == null || filter.trim().isEmpty()) {
      return new HashSet<>();
    }

    SqlParser parser = SqlParser.create(filter);
    try {
      SqlNode expression = parser.parseExpression();
      Set<String> fieldNames = new HashSet<>();
      extractFieldNames(expression, fieldNames);
      return fieldNames;
    } catch (Exception exception) {
      throw new RuntimeException(
          String.format("Encountered an error when parsing filter: '%s'", filter), exception);
    }
  }

  static void validateSyntax(String filter) {
    try {
      validateSyntax(SqlParser.create(filter).parseExpression());
    } catch (SqlParseException exception) {
      throw new IllegalArgumentException(
          String.format("Encountered an error when parsing filter: '%s'", filter), exception);
    }
  }

  private static void validateSyntax(SqlNode expression) {
    if (expression instanceof SqlIdentifier) {
      return;
    }
    checkArgument(
        expression instanceof SqlBasicCall, "Unsupported filter expression: %s", expression);
    SqlBasicCall call = (SqlBasicCall) expression;
    SqlKind kind = call.getKind();
    checkArgument(SUPPORTED_OPS.contains(kind), "Unsupported filter operation: %s", kind);
    switch (kind) {
      case AND:
      case OR:
        validateSyntax(getLeftChild(call));
        validateSyntax(getRightChild(call));
        break;
      case IS_NULL:
      case IS_NOT_NULL:
        getOnlyChild(call);
        break;
      case IN:
      case NOT_IN:
        getLiteralList(call);
        break;
      default:
        getComparisonColumn(call);
    }
  }

  private static void extractFieldNames(SqlNode node, Set<String> fieldNames) {
    if (node instanceof SqlIdentifier) {
      fieldNames.add(getFieldName((SqlIdentifier) node));
    } else if (node instanceof SqlBasicCall) {
      // recursively check operands
      SqlBasicCall call = (SqlBasicCall) node;
      for (SqlNode operand : call.getOperandList()) {
        extractFieldNames(operand, fieldNames);
      }
    } else if (node instanceof SqlNodeList) {
      // For IN clauses, the right-hand side is a SqlNodeList, so iterate through its elements
      SqlNodeList nodeList = (SqlNodeList) node;
      for (SqlNode element : nodeList.getList()) {
        if (element != null) {
          extractFieldNames(element, fieldNames);
        }
      }
    }
    // SqlLiteral nodes do not contain field names, so we can ignore them.
  }

  /**
   * parses a SQL filter expression string into an Iceberg {@link Expression} that can be used for
   * data pruning.
   */
  public static Expression convert(@Nullable String filter, Schema schema) {
    if (filter == null) {
      return Expressions.alwaysTrue();
    }

    SqlParser parser = SqlParser.create(filter);
    try {
      SqlNode expression = parser.parseExpression();
      return convert(expression, schema);
    } catch (Exception exception) {
      throw new RuntimeException(
          String.format("Encountered an error when parsing filter: '%s'", filter), exception);
    }
  }

  private static Expression convert(SqlNode expression, Schema schema) throws SqlParseException {
    if (expression instanceof SqlIdentifier) {
      String fieldName = getFieldName((SqlIdentifier) expression);
      Types.NestedField field = findField(fieldName, schema);
      if (field.type().equals(Types.BooleanType.get())) {
        return Expressions.equal(schema.findColumnName(field.fieldId()), true);
      }
    }
    checkArgument(
        expression instanceof SqlBasicCall,
        String.format(
            "Expected SqlBasicCall, got %s: %s", expression.getClass().getName(), expression));
    SqlBasicCall call = (SqlBasicCall) expression;

    SqlOperator op = call.getOperator();
    SqlKind kind = op.getKind();

    Operation operation =
        checkArgumentNotNull(
            FILTERS.get(kind),
            "Unable to convert SQL operation '%s' in Iceberg expression: %s",
            kind,
            expression.toString());

    Expression converted = convertOperation(operation, call, schema);
    return leaveOutNullsAsSqlDoes(operation, call, schema, converted);
  }

  private static Expression convertOperation(Operation operation, SqlBasicCall call, Schema schema)
      throws SqlParseException {
    switch (operation) {
      case IS_NULL:
        return Expressions.isNull(columnNameOf(getOnlyChild(call), schema));
      case NOT_NULL:
        return Expressions.notNull(columnNameOf(getOnlyChild(call), schema));
      case LT:
        return convertFieldAndLiteral(
            Expressions::lessThan, Expressions::greaterThan, call, schema);
      case LT_EQ:
        return convertFieldAndLiteral(
            Expressions::lessThanOrEqual, Expressions::greaterThanOrEqual, call, schema);
      case GT:
        return convertFieldAndLiteral(
            Expressions::greaterThan, Expressions::lessThan, call, schema);
      case GT_EQ:
        return convertFieldAndLiteral(
            Expressions::greaterThanOrEqual, Expressions::lessThanOrEqual, call, schema);
      case EQ:
        return convertFieldAndLiteral(
            (ref, lit) -> {
              if (NaNUtil.isNaN(lit)) {
                return Expressions.isNaN(ref);
              } else {
                return Expressions.equal(ref, lit);
              }
            },
            call,
            schema);
      case NOT_EQ:
        return convertFieldAndLiteral(
            (ref, lit) -> {
              if (NaNUtil.isNaN(lit)) {
                return Expressions.notNaN(ref);
              } else {
                return Expressions.notEqual(ref, lit);
              }
            },
            call,
            schema);
      case IN:
        return convertFieldInLiteral(Operation.IN, call, schema);
      case NOT_IN:
        return convertFieldInLiteral(Operation.NOT_IN, call, schema);
      case AND:
        return convertLogicalExpr(Expressions::and, call, schema);
      case OR:
        return convertLogicalExpr(Expressions::or, call, schema);
      default:
        throw new IllegalArgumentException(
            String.format("Unsupported operation '%s' in filter expression: %s", operation, call));
    }
  }

  /**
   * Iceberg evaluates these to true on a null value: nulls compare lower than any value, and notEq
   * and notIn negate eq and in. Under SQL they are unknown on null and leave the row out.
   */
  private static final Set<Operation> TRUE_ON_NULL =
      ImmutableSet.of(Operation.LT, Operation.LT_EQ, Operation.NOT_EQ, Operation.NOT_IN);

  /** Comparisons whose column can stand on either side. */
  private static final Set<Operation> COMPARISONS =
      ImmutableSet.of(
          Operation.LT, Operation.LT_EQ, Operation.GT, Operation.GT_EQ, Operation.NOT_EQ);

  /**
   * Decided by the operation as read with the column first, not by the converted form, so that a
   * comparison converted to a constant is guarded too.
   */
  private static Expression leaveOutNullsAsSqlDoes(
      Operation operation, SqlBasicCall call, Schema schema, Expression converted) {
    SqlIdentifier column;
    Operation onColumn;
    if (operation == Operation.NOT_IN) {
      column = call.operand(0);
      onColumn = operation;
    } else if (!COMPARISONS.contains(operation)) {
      return converted;
    } else if (call.operand(0) instanceof SqlIdentifier) {
      column = call.operand(0);
      onColumn = operation;
    } else {
      column = call.operand(1);
      onColumn = operation.flipLR();
    }
    if (!TRUE_ON_NULL.contains(onColumn)) {
      return converted;
    }
    // Mapping SQL's unknown to false is right only because the filter grammar has no NOT.
    return Expressions.and(Expressions.notNull(columnNameOf(column, schema)), converted);
  }

  private static Types.NestedField findField(String name, Schema schema) {
    return checkArgumentNotNull(
        schema.caseInsensitiveFindField(name), "Unknown filter column: %s", name);
  }

  private static String columnNameOf(SqlIdentifier column, Schema schema) {
    Types.NestedField field = findField(getFieldName(column), schema);
    return schema.findColumnName(field.fieldId());
  }

  private static SqlIdentifier getOnlyChild(SqlBasicCall call) {
    checkArgument(
        call.operandCount() == 1,
        "Expected only 1 operand but got %s in filter: %s",
        call.getOperandList(),
        call.toString());
    SqlNode ref = call.operand(0);
    checkArgument(ref instanceof SqlIdentifier, "Expected operand '%s' to be a reference.", ref);
    return (SqlIdentifier) ref;
  }

  private static String getFieldName(SqlIdentifier identifier) {
    if (identifier.isSimple()) {
      return identifier.getSimple();
    }
    return String.join(".", identifier.names);
  }

  private static SqlNode getLeftChild(SqlBasicCall call) {
    checkArgument(
        call.operandCount() == 2,
        "Expected 2 operands but got %s in filter: %s",
        call.getOperandList(),
        call.toString());
    return call.operand(0);
  }

  private static SqlNode getRightChild(SqlBasicCall call) {
    checkArgument(
        call.operandCount() == 2,
        "Expected 2 operands but got %s in filter: %s",
        call.getOperandList(),
        call.toString());
    return call.operand(1);
  }

  private static Expression convertLogicalExpr(
      BiFunction<Expression, Expression, Expression> expr, SqlBasicCall call, Schema schema)
      throws SqlParseException {
    SqlNode left = getLeftChild(call);
    SqlNode right = getRightChild(call);
    return expr.apply(convert(left, schema), convert(right, schema));
  }

  private static List<SqlNode> getLiteralList(SqlBasicCall call) {
    checkArgument(
        call.operandCount() == 2,
        "Expected only 2 operands but got %s: %s",
        call.operandCount(),
        call);
    SqlNode term = call.operand(0);
    SqlNode value = call.operand(1);
    checkArgument(
        term instanceof SqlIdentifier,
        "Expected left hand side to be a field identifier but got " + term.getClass());
    checkArgument(
        value instanceof SqlNodeList,
        "Expected right hand side to be a list but got " + value.getClass());
    List<SqlNode> list =
        ((SqlNodeList) value)
            .getList().stream().filter(Objects::nonNull).collect(Collectors.toList());
    checkArgument(
        list.stream().allMatch(o -> o instanceof SqlLiteral),
        "Expected a list of literals in filter: %s",
        call);
    return list;
  }

  private static Expression convertFieldInLiteral(Operation op, SqlBasicCall call, Schema schema) {
    List<SqlNode> list = getLiteralList(call);
    Types.NestedField field = findField(getFieldName(call.operand(0)), schema);
    String name = schema.findColumnName(field.fieldId());
    TypeID type = field.type().typeId();
    // SQL NOT IN with a NULL member is never TRUE, so it selects no rows.
    if (op == Operation.NOT_IN
        && list.stream().anyMatch(o -> ((SqlLiteral) o).getTypeName() == SqlTypeName.NULL)) {
      return Expressions.alwaysFalse();
    }
    List<Object> values =
        list.stream()
            .filter(o -> ((SqlLiteral) o).getTypeName() != SqlTypeName.NULL)
            .map(o -> convertLiteral((SqlLiteral) o, name, type))
            // no row equals a value finer than its column
            .filter(v -> !isFinerThanMicros(type, v))
            .collect(Collectors.toList());
    if (values.isEmpty()) {
      return op == Operation.IN ? Expressions.alwaysFalse() : Expressions.alwaysTrue();
    }
    return op == Operation.IN ? Expressions.in(name, values) : Expressions.notIn(name, values);
  }

  private static Expression convertFieldAndLiteral(
      BiFunction<String, Object, Expression> expr, SqlBasicCall call, Schema schema) {
    return convertFieldAndLiteral(expr, expr, call, schema);
  }

  private static Expression convertFieldAndLiteral(
      BiFunction<String, Object, Expression> convertLR,
      BiFunction<String, Object, Expression> convertRL,
      SqlBasicCall call,
      Schema schema) {
    SqlIdentifier column = getComparisonColumn(call);
    boolean columnFirst = call.operand(0) instanceof SqlIdentifier;
    SqlLiteral literal = call.operand(columnFirst ? 1 : 0);
    BiFunction<String, Object, Expression> comparison = columnFirst ? convertLR : convertRL;
    Types.NestedField field = findField(getFieldName(column), schema);
    String name = schema.findColumnName(field.fieldId());
    TypeID type = field.type().typeId();
    // A comparison with SQL NULL is UNKNOWN, so it never selects a row in a WHERE filter.
    if (literal.getTypeName() == SqlTypeName.NULL) {
      return Expressions.alwaysFalse();
    }
    Object value = convertLiteral(literal, name, type);
    return roundToMicros(comparison.apply(name, value), type, value);
  }

  private static SqlIdentifier getComparisonColumn(SqlBasicCall call) {
    SqlNode left = getLeftChild(call);
    SqlNode right = getRightChild(call);
    if (left instanceof SqlIdentifier && right instanceof SqlLiteral) {
      return (SqlIdentifier) left;
    } else if (left instanceof SqlLiteral && right instanceof SqlIdentifier) {
      return (SqlIdentifier) right;
    }
    throw new IllegalArgumentException("Unsupported operands for expression: " + call);
  }

  /** Whether {@code value} is a nanos literal for a micros column, which can't hold it. */
  private static boolean isFinerThanMicros(TypeID type, Object value) {
    return (type == TypeID.TIME || type == TypeID.TIMESTAMP) && value instanceof Literal;
  }

  /**
   * Rounds a finer value to the neighboring microsecond that keeps the same rows, since the column
   * holds nothing between the two. No row equals the value, and every non-null row differs from it;
   * the null guard in {@link #leaveOutNullsAsSqlDoes} then leaves out the null rows, as for any
   * {@code <>}.
   */
  private static Expression roundToMicros(Expression comparison, TypeID type, Object value) {
    if (!isFinerThanMicros(type, value)) {
      return comparison;
    }
    String name = ((UnboundPredicate<?>) comparison).ref().name();
    long below = Math.floorDiv((Long) checkStateNotNull(((Literal<?>) value).value()), 1000L);
    // TIME cannot serialize a literal at midnight of the following day.
    boolean atEndOfDay = type == TypeID.TIME && below == 86_399_999_999L;
    switch (comparison.op()) {
      case LT:
        return atEndOfDay
            ? Expressions.lessThanOrEqual(name, below)
            : Expressions.lessThan(name, below + 1);
      case LT_EQ:
        return Expressions.lessThanOrEqual(name, below);
      case GT:
        return Expressions.greaterThan(name, below);
      case GT_EQ:
        return atEndOfDay
            ? Expressions.greaterThan(name, below)
            : Expressions.greaterThanOrEqual(name, below + 1);
      case EQ:
        return Expressions.alwaysFalse();
      case NOT_EQ:
        return Expressions.alwaysTrue();
      default:
        throw new IllegalStateException("Unexpected comparison: " + comparison);
    }
  }

  private static Object convertLiteral(SqlLiteral literal, String field, TypeID type) {
    SqlTypeName typeName = literal.getTypeName();
    switch (type) {
      case BOOLEAN:
        return literal.getValueAs(Boolean.class);
      case INTEGER:
        return literal.getValueAs(Integer.class);
      case LONG:
        return literal.getValueAs(Long.class);
      case FLOAT:
        return literal.getValueAs(Float.class);
      case DOUBLE:
        return literal.getValueAs(Double.class);
      case DECIMAL:
        return literal.getValueAs(BigDecimal.class);
      case STRING:
        return literal.getValueAs(String.class);
      case DATE:
        LocalDate date;
        if (SqlTypeName.STRING_TYPES.contains(typeName) || SqlTypeName.UNKNOWN.equals(typeName)) {
          date = LocalDate.parse(literal.getValueAs(String.class));
        } else if (SqlTypeName.DATE.equals(typeName)) {
          DateString dateValue = literal.getValueAs(DateString.class);
          date = LocalDate.parse(dateValue.toString());
        } else {
          throw new IllegalArgumentException("Unexpected date type: " + literal.getTypeName());
        }
        return DateTimeUtil.daysFromDate(date);
      case TIME:
        LocalTime time;
        if (SqlTypeName.STRING_TYPES.contains(typeName) || SqlTypeName.UNKNOWN.equals(typeName)) {
          time = LocalTime.parse(literal.getValueAs(String.class));
        } else if (SqlTypeName.TIME.equals(typeName)) {
          TimeString timeString = literal.getValueAs(TimeString.class);
          time = LocalTime.parse(timeString.toString());
        } else {
          throw new IllegalArgumentException("Unexpected date type: " + literal.getTypeName());
        }
        if (!time.truncatedTo(ChronoUnit.MICROS).equals(time)) {
          return Expressions.nanos(time.toNanoOfDay());
        }
        return DateTimeUtil.microsFromTime(time);
      case TIMESTAMP:
      case TIMESTAMP_NANO:
        LocalDateTime datetime;
        if (SqlTypeName.STRING_TYPES.contains(typeName) || SqlTypeName.UNKNOWN.equals(typeName)) {
          String value = literal.getValueAs(String.class);
          datetime = getLocalDateTime(value);
        } else if (SqlTypeName.DATE.equals(typeName)) {
          DateString dateString = literal.getValueAs(DateString.class);
          datetime = LocalDateTime.of(LocalDate.parse(dateString.toString()), LocalTime.MIN);
        } else if (SqlTypeName.TIMESTAMP.equals(typeName)) {
          TimestampString timestampString = literal.getValueAs(TimestampString.class);
          datetime = getLocalDateTime(timestampString.toString());
        } else {
          throw new IllegalArgumentException("Unexpected timestamp type: " + literal.getTypeName());
        }
        if (type == TypeID.TIMESTAMP_NANO) {
          // a Long literal on a nanos column would read as micros
          return Expressions.nanos(DateTimeUtil.nanosFromTimestamp(datetime));
        }
        if (!datetime.truncatedTo(ChronoUnit.MICROS).equals(datetime)) {
          // finer than the column, so callers round it by operator (see isFinerThanMicros)
          return Expressions.nanos(DateTimeUtil.nanosFromTimestamp(datetime));
        }
        return DateTimeUtil.microsFromTimestamp(datetime);
      default:
        throw new IllegalArgumentException(
            String.format("Unsupported filter type in field '%s': %s", field, type));
    }
  }

  private static LocalDateTime getLocalDateTime(String value) {
    LocalDateTime datetime;
    for (DateTimeFormatter formatter : DATE_TIME_FORMATTERS) {
      try {
        datetime = LocalDateTime.parse(value, formatter);
        return datetime;
      } catch (DateTimeParseException ignored) {
        // Ignore and try the next formatter.
      }
    }
    return LocalDateTime.of(LocalDate.parse(value), LocalTime.MIN);
  }

  private static final List<DateTimeFormatter> DATE_TIME_FORMATTERS =
      Arrays.asList(
          DateTimeFormatter.ISO_LOCAL_DATE_TIME, // e.g., 2023-10-26T10:30:00[.SSSSSSSSS]
          new DateTimeFormatterBuilder()
              .parseCaseInsensitive()
              .append(ISO_LOCAL_DATE)
              .appendLiteral(' ')
              .append(ISO_LOCAL_TIME)
              .toFormatter(), // e.g. 2023-10-26 10:30:00[.SSSSSSSSS]
          ISO_LOCAL_DATE // For cases where you only have a date, then combine with a default time
          );
}
