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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.beam.sdk.extensions.sql.BeamSqlCli;
import org.apache.beam.sdk.extensions.sql.impl.BeamSqlEnv;
import org.apache.beam.sdk.extensions.sql.impl.JdbcDriver;
import org.apache.beam.sdk.extensions.sql.impl.ParseException;
import org.apache.beam.sdk.extensions.sql.meta.catalog.Catalog;
import org.apache.beam.sdk.extensions.sql.meta.catalog.CatalogRegistrar;
import org.apache.beam.sdk.extensions.sql.meta.catalog.InMemoryCatalog;
import org.apache.beam.sdk.extensions.sql.meta.catalog.InMemoryCatalogManager;
import org.apache.beam.sdk.extensions.sql.meta.catalog.Procedure;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.testing.CrashingRunner;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.runtime.CalciteContextException;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.pretty.SqlPrettyWriter;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for {@code CALL} procedure statements ({@link SqlCallProcedure}).
 *
 * <p>Uses a test-only {@link Catalog} that exposes a recording test procedure.
 */
public class SqlCallProcedureTest {
  private static final String TEST_CATALOG_TYPE = "test_with_procedures";
  private static final String MAINTENANCE_CATALOG_TYPE = "test_maintenance_namespace";

  private InMemoryCatalogManager catalogManager;
  private BeamSqlEnv env;

  @Before
  public void setUp() {
    TestProcedure.reset();
    NoOpProcedure.reset();
    TypesProcedure.reset();
    catalogManager = new InMemoryCatalogManager();
    env =
        BeamSqlEnv.builder(catalogManager)
            .setPipelineOptions(PipelineOptionsFactory.create())
            .build();
    env.executeDdl("CREATE CATALOG test_cat TYPE '" + TEST_CATALOG_TYPE + "'");
  }

  private void useTestCatalog() {
    env.executeDdl("USE CATALOG test_cat");
  }

  @Test
  public void testCallProcedure_positionalArgs() {
    useTestCatalog();
    // A string literal can continue on the next line.
    env.executeDdl("CALL test_proc('db.tbl', 12345, true, 0.75, 'hel'\n'lo')");

    assertEquals(1, TestProcedure.executeCount.get());
    assertEquals(
        Row.withSchema(TestProcedure.PARAMETERS)
            .addValues("db.tbl", 12345L, true, 0.75, "hello")
            .build(),
        TestProcedure.lastArgs.get());
  }

  @Test
  public void testCallProcedure_positionalArgs_omitsTrailingOptional() {
    useTestCatalog();
    env.executeDdl("CALL test_proc('db.tbl', 42)");

    assertEquals(1, TestProcedure.executeCount.get());
    assertEquals(
        Row.withSchema(TestProcedure.PARAMETERS).addValues("db.tbl", 42L, null, null, null).build(),
        TestProcedure.lastArgs.get());
  }

  @Test
  public void testCallProcedure_namedArgs_anyOrder() {
    useTestCatalog();
    // 'table' and 'where' are reserved words, but work as argument names.
    env.executeDdl("CALL test_proc(snapshot_id => 42, WHERE => 'n', table => 'db.tbl')");

    assertEquals(1, TestProcedure.executeCount.get());
    assertEquals(
        Row.withSchema(TestProcedure.PARAMETERS).addValues("db.tbl", 42L, null, null, "n").build(),
        TestProcedure.lastArgs.get());
  }

  @Test
  public void testCallProcedure_emptyArgs() {
    useTestCatalog();
    env.executeDdl("CALL noop_proc()");

    assertEquals(1, NoOpProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_negativeNumberArg() {
    useTestCatalog();
    env.executeDdl("CALL test_proc('db.tbl', -42)");

    Row args = TestProcedure.lastArgs.get();
    assertEquals(Long.valueOf(-42L), args.getInt64("snapshot_id"));
    assertEquals(1, TestProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_nullForOptionalArg() {
    useTestCatalog();
    // UNKNOWN is the NULL boolean.
    for (String nullArg : ImmutableList.of("NULL", "UNKNOWN")) {
      env.executeDdl("CALL test_proc('db.tbl', 1, " + nullArg + ")");
      assertNull(nullArg, TestProcedure.lastArgs.get().getBoolean("use_caching"));
    }
    assertEquals(2, TestProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_mixedArgs_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc('db.tbl', snapshot_id => 42)"));
    assertThat(
        e.getMessage(), containsString("Mixing named and positional arguments is not supported"));
    assertEquals(0, TestProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_missingRequiredArg_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc(table => 'db.tbl')"));
    assertThat(e.getMessage(), containsString("Missing required argument(s)"));
    assertThat(e.getMessage(), containsString("snapshot_id"));
  }

  @Test
  public void testCallProcedure_unknownArgName_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () ->
                env.executeDdl(
                    "CALL test_proc(table => 'db.tbl', snapshot_id => 1, bad_param => 2)"));
    assertThat(e.getMessage(), containsString("does not accept an argument named 'bad_param'"));
  }

  @Test
  public void testCallProcedure_duplicateArgName_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc(table => 'a', table => 'b', snapshot_id => 1)"));
    assertThat(e.getMessage(), containsString("Duplicate argument name 'table'"));
  }

  @Test
  public void testCallProcedure_tooManyArgs_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc('a', 1, true, 0.5, 'n', 'extra')"));
    assertThat(e.getMessage(), containsString("Too many arguments"));
    assertThat(e.getMessage(), containsString("expected at most 5, got 6"));
  }

  @Test
  public void testCallProcedure_nonLiteralArg_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class, () -> env.executeDdl("CALL test_proc('db.tbl', 1 + 2)"));
    assertThat(e.getMessage(), containsString("must be a literal"));
  }

  @Test
  public void testCallProcedure_typeMismatch_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc('db.tbl', 'not_a_number')"));
    assertThat(e.getMessage(), containsString("snapshot_id"));
    assertThat(e.getMessage(), containsString("expects type BIGINT"));
  }

  @Test
  public void testCallProcedure_dateTimeAndCollectionArgs() {
    useTestCatalog();
    env.executeDdl(
        "CALL types_proc(day => DATE '2026-10-23', "
            + "timestamp => TIMESTAMP '2026-10-23 01:02:03.456', "
            + "tags => ARRAY['a', 'b'], props => MAP['x', 1, 'y', 2], point => ROW(1.5, -2.5))");

    assertEquals(
        Row.withSchema(TypesProcedure.PARAMETERS)
            .addValues(
                LocalDate.of(2026, 10, 23),
                Instant.parse("2026-10-23T01:02:03.456Z"),
                ImmutableList.of("a", "b"),
                ImmutableMap.of("x", 1L, "y", 2L),
                Row.withSchema(TypesProcedure.POINT).addValues(1.5, -2.5).build(),
                null)
            .build(),
        TypesProcedure.lastArgs.get());
  }

  @Test
  public void testCallProcedure_argumentTypeErrors() {
    useTestCatalog();
    Map<String, String> errorsByArg =
        ImmutableMap.<String, String>builder()
            .put(
                "day => '2026-10-23'", "Argument 'day' of procedure 'types_proc' expects type DATE")
            .put(
                "timestamp => DATE '2026-10-23'",
                "Argument 'timestamp' of procedure 'types_proc' expects type TIMESTAMP")
            .put("tags => 'a'", "Argument 'tags' of procedure 'types_proc' expects type ARRAY")
            .put(
                "tags => ARRAY[1, 2]",
                "Argument 'tags' of procedure 'types_proc' expects type VARCHAR")
            .put(
                "tags => ARRAY['a', NULL]",
                "Argument 'tags' of procedure 'types_proc' cannot contain NULL")
            .put(
                "props => MAP['x', 'one']",
                "Argument 'props' of procedure 'types_proc' expects type BIGINT")
            .put(
                "props => MAP['x', 1, 'x', 2]",
                "Argument 'props' of procedure 'types_proc' has a duplicate MAP key 'x'")
            .put(
                "point => ROW(1.5)",
                "Argument 'point' of procedure 'types_proc' expects a row with 2 fields, but got 1")
            .put(
                "point => ROW(1e400, 0)",
                "Argument 'point' of procedure 'types_proc' expects type DOUBLE")
            .put(
                "point => ROW(1e-400, 0)",
                "Argument 'point' of procedure 'types_proc' expects type DOUBLE")
            .put(
                "time => TIME '01:02:03'",
                "Parameter 'time' of procedure 'types_proc' has type "
                    + "LOGICAL_TYPE<beam:logical_type:time:v1>, which is not yet supported")
            .build();
    for (Map.Entry<String, String> error : errorsByArg.entrySet()) {
      CalciteContextException e =
          assertThrows(
              error.getKey(),
              CalciteContextException.class,
              () -> env.executeDdl("CALL types_proc(" + error.getKey() + ")"));
      assertThat(error.getKey(), e.getMessage(), containsString(error.getValue()));
    }
    assertEquals(0, TypesProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_nullForRequiredArg_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_proc(table => NULL, snapshot_id => 1)"));
    assertThat(e.getMessage(), containsString("'table'"));
    assertThat(e.getMessage(), containsString("cannot be NULL"));
  }

  @Test
  public void testCallProcedure_systemNamespace() {
    useTestCatalog();
    env.executeDdl("CALL system.test_proc('db.tbl', 7)");

    Row args = TestProcedure.lastArgs.get();
    assertEquals(Long.valueOf(7L), args.getInt64("snapshot_id"));
    assertEquals(1, TestProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_fullyQualified() {
    // Current catalog remains 'default'; qualify the test catalog explicitly.
    env.executeDdl("CALL test_cat.system.test_proc('db.tbl', 99)");

    Row args = TestProcedure.lastArgs.get();
    assertEquals(Long.valueOf(99L), args.getInt64("snapshot_id"));
    assertEquals(1, TestProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_caseInsensitiveResolution() {
    useTestCatalog();
    env.executeDdl("CALL SYSTEM.TEST_PROC(TABLE => 'db.tbl', SNAPSHOT_ID => 3, minratio => 0.5)");

    assertEquals(1, TestProcedure.executeCount.get());
    Row args = TestProcedure.lastArgs.get();
    assertEquals(Long.valueOf(3L), args.getInt64("snapshot_id"));
    assertEquals(Double.valueOf(0.5), args.getDouble("minRatio"));
  }

  @Test
  public void testCallProcedure_twoPartNonSystemNamespace_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class, () -> env.executeDdl("CALL foo.test_proc('db.tbl', 1)"));
    assertThat(
        e.getMessage(),
        containsString("Procedure 'foo.test_proc' not found in catalog 'test_cat'"));
  }

  @Test
  public void testCallProcedure_threePartNonSystemNamespace_error() {
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL test_cat.foo.test_proc('db.tbl', 1)"));
    assertThat(
        e.getMessage(),
        containsString("Procedure 'foo.test_proc' not found in catalog 'test_cat'"));
  }

  @Test
  public void testCallProcedure_tooManyNameParts_error() {
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class, () -> env.executeDdl("CALL a.b.c.d('db.tbl', 1)"));
    assertThat(e.getMessage(), containsString("Invalid procedure name 'a.b.c.d'"));
  }

  @Test
  public void testCallProcedure_catalogChoosesNamespace() {
    env.executeDdl("CREATE CATALOG custom_cat TYPE '" + MAINTENANCE_CATALOG_TYPE + "'");
    env.executeDdl("CALL custom_cat.maintenance.noop_proc()");
    assertEquals(1, NoOpProcedure.executeCount.get());

    // 'system' means nothing to this catalog.
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL custom_cat.system.noop_proc()"));
    assertThat(
        e.getMessage(),
        containsString("Procedure 'system.noop_proc' not found in catalog 'custom_cat'"));
  }

  @Test
  public void testCallProcedure_unknownCatalog_error() {
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class,
            () -> env.executeDdl("CALL nope.system.test_proc('db.tbl', 1)"));
    assertThat(e.getMessage(), containsString("Catalog 'nope' not found"));
  }

  @Test
  public void testCallProcedure_unknownProcedure_error() {
    useTestCatalog();
    CalciteContextException e =
        assertThrows(CalciteContextException.class, () -> env.executeDdl("CALL nope_proc()"));
    assertThat(e.getMessage(), containsString("Procedure 'nope_proc' not found in catalog"));
    assertThat(e.getMessage(), containsString("test_cat"));
  }

  @Test
  public void testCallProcedure_catalogWithoutProcedureSupport_error() {
    // The default in-memory catalog provides no procedures.
    CalciteContextException e =
        assertThrows(
            CalciteContextException.class, () -> env.executeDdl("CALL test_proc('db.tbl', 1)"));
    assertThat(e.getMessage(), containsString("Procedure 'test_proc' not found in catalog"));
    assertThat(e.getMessage(), containsString("default"));
  }

  @Test
  public void testCallProcedure_missingParens_error() {
    useTestCatalog();
    assertThrows(ParseException.class, () -> env.executeDdl("CALL test_proc"));
  }

  @Test
  public void testCallProcedure_isDdl() {
    assertTrue(env.isDdl("CALL test_proc('db.tbl', 1)"));
  }

  @Test
  public void testCallProcedure_throughBeamSqlCli() {
    InMemoryCatalogManager cliCatalogManager = new InMemoryCatalogManager();
    BeamSqlCli cli = new BeamSqlCli().catalogManager(cliCatalogManager);
    cli.execute("CREATE CATALOG cli_cat TYPE '" + TEST_CATALOG_TYPE + "'");
    cli.execute("USE CATALOG cli_cat");
    cli.execute("CALL test_proc('db.tbl', 5)");

    assertEquals(1, TestProcedure.executeCount.get());
    Row args = TestProcedure.lastArgs.get();
    assertEquals(Long.valueOf(5L), args.getInt64("snapshot_id"));
  }

  @Test
  public void testCallProcedure_getsEnvPipelineOptions() {
    PipelineOptions envOptions =
        PipelineOptionsFactory.fromArgs("--jobName=call-from-env").create();
    envOptions.setRunner(CrashingRunner.class);
    BeamSqlEnv envWithOptions =
        BeamSqlEnv.builder(new InMemoryCatalogManager()).setPipelineOptions(envOptions).build();
    envWithOptions.executeDdl("CREATE CATALOG test_cat TYPE '" + TEST_CATALOG_TYPE + "'");
    envWithOptions.executeDdl("CALL test_cat.system.test_proc('db.tbl', 1)");

    PipelineOptions procedureOptions = TestProcedure.lastOptions.get();
    assertEquals("call-from-env", procedureOptions.getJobName());
    assertEquals(CrashingRunner.class, procedureOptions.getRunner());
    // The procedure gets a copy, so changing it leaves the caller's options alone.
    procedureOptions.setJobName("changed-by-procedure");
    assertEquals("call-from-env", envOptions.getJobName());
  }

  @Test
  public void testCallProcedure_getsSetOptionsOverJdbc() throws Exception {
    ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();
    try (Connection connection = DriverManager.getConnection(JdbcDriver.CONNECT_STRING_PREFIX);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE CATALOG test_cat TYPE '" + TEST_CATALOG_TYPE + "'");
      statement.execute("SET jobName = 'call-from-set'");
      // A JDBC client can call the driver from a thread with its own context class loader.
      Thread.currentThread().setContextClassLoader(new ClassLoader(null) {});
      statement.execute("CALL test_cat.system.test_proc('db.tbl', 1)");
    } finally {
      Thread.currentThread().setContextClassLoader(originalClassLoader);
    }

    assertEquals("call-from-set", TestProcedure.lastOptions.get().getJobName());
    // Like a query, the procedure runs with Beam's class loader.
    assertEquals(SqlCallProcedure.class.getClassLoader(), TestProcedure.lastClassLoader.get());
  }

  @Test
  public void testCallProcedure_returnsRowsOverJdbc() throws Exception {
    try (Connection connection = DriverManager.getConnection(JdbcDriver.CONNECT_STRING_PREFIX);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE CATALOG test_cat TYPE '" + TEST_CATALOG_TYPE + "'");
      ResultSet result =
          statement.executeQuery(
              "CALL test_cat.system.summary_proc(table => 'db.tbl', added => 3, removed => 1)");

      assertEquals(2, result.getMetaData().getColumnCount());
      assertEquals("kind", result.getMetaData().getColumnLabel(1));
      assertEquals("file_count", result.getMetaData().getColumnLabel(2));
      List<List<Object>> rows = new ArrayList<>();
      while (result.next()) {
        rows.add(ImmutableList.of(result.getString(1), result.getLong(2)));
      }
      assertEquals(
          ImmutableList.of(ImmutableList.of("added", 3L), ImmutableList.of("removed", 1L)), rows);
    }
  }

  @Test
  public void testCallProcedure_withoutOutput_returnsNoResultSetOverJdbc() throws Exception {
    try (Connection connection = DriverManager.getConnection(JdbcDriver.CONNECT_STRING_PREFIX);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE CATALOG test_cat TYPE '" + TEST_CATALOG_TYPE + "'");

      assertFalse(statement.execute("CALL test_cat.system.noop_proc()"));
    }
    assertEquals(1, NoOpProcedure.executeCount.get());
  }

  @Test
  public void testCallProcedure_outputNotMatchingSchema_error() {
    useTestCatalog();
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> env.executeDdl("CALL bad_output_proc()"));
    assertThat(
        e.getMessage(),
        containsString(
            "Procedure 'bad_output_proc' returned a row that doesn't match its output schema"));
  }

  @Test
  public void testUnparseCallProcedure() {
    SqlCallProcedure call =
        new SqlCallProcedure(
            SqlParserPos.ZERO,
            new SqlIdentifier(Arrays.asList("my_cat", "system", "test_proc"), SqlParserPos.ZERO),
            ImmutableList.of(
                SqlLiteral.createCharString("db.tbl", SqlParserPos.ZERO),
                SqlStdOperatorTable.ARGUMENT_ASSIGNMENT.createCall(
                    SqlParserPos.ZERO,
                    SqlLiteral.createExactNumeric("5", SqlParserPos.ZERO),
                    new SqlIdentifier("snapshot_id", SqlParserPos.ZERO))));

    SqlPrettyWriter sqlWriter =
        new SqlPrettyWriter(SqlPrettyWriter.config().withDialect(AnsiSqlDialect.DEFAULT));
    call.unparse(sqlWriter, 0, 0);
    assertEquals(
        "CALL `my_cat`.`system`.`test_proc`('db.tbl', `snapshot_id` => 5)",
        sqlWriter.toSqlString().getSql());
  }

  /**
   * Test-only catalog exposing procedures: a static registry map of procedure names to suppliers.
   */
  public static class TestProcedureCatalog extends InMemoryCatalog {
    private static final Map<String, Supplier<Procedure>> PROCEDURES =
        ImmutableMap.of(
            TestProcedure.NAME, TestProcedure::new,
            NoOpProcedure.NAME, NoOpProcedure::new,
            TypesProcedure.NAME, TypesProcedure::new,
            SummaryProcedure.NAME, SummaryProcedure::new,
            BadOutputProcedure.NAME, BadOutputProcedure::new);

    public TestProcedureCatalog(String name, Map<String, String> properties) {
      super(name, properties);
    }

    @Override
    public String type() {
      return TEST_CATALOG_TYPE;
    }

    @Override
    public @Nullable Procedure loadProcedure(@Nullable String namespace, String name) {
      // Like Iceberg's catalog: procedures live in 'system', which CALL may leave out.
      if (namespace != null && !namespace.equalsIgnoreCase("system")) {
        return null;
      }
      Supplier<Procedure> supplier = PROCEDURES.get(name);
      return supplier == null ? null : supplier.get();
    }
  }

  /** Test-only catalog that keeps the same procedures in a 'maintenance' namespace instead. */
  public static class MaintenanceNamespaceCatalog extends TestProcedureCatalog {
    public MaintenanceNamespaceCatalog(String name, Map<String, String> properties) {
      super(name, properties);
    }

    @Override
    public String type() {
      return MAINTENANCE_CATALOG_TYPE;
    }

    @Override
    public @Nullable Procedure loadProcedure(@Nullable String namespace, String name) {
      return "maintenance".equals(namespace) ? super.loadProcedure(null, name) : null;
    }
  }

  /** Registers the test catalogs for {@code CREATE CATALOG ... TYPE}. */
  @AutoService(CatalogRegistrar.class)
  public static class TestProcedureCatalogRegistrar implements CatalogRegistrar {
    @Override
    public Iterable<Class<? extends Catalog>> getCatalogs() {
      return ImmutableList.of(TestProcedureCatalog.class, MaintenanceNamespaceCatalog.class);
    }
  }

  /** A recording test procedure with required and optional parameters. */
  private static class TestProcedure implements Procedure {
    static final String NAME = "test_proc";
    static final Schema PARAMETERS =
        Schema.builder()
            .addStringField("table")
            .addInt64Field("snapshot_id")
            .addNullableBooleanField("use_caching")
            .addNullableDoubleField("minRatio") // camelCase: argument names match in any case
            .addNullableStringField("where")
            .build();

    private static final AtomicReference<@Nullable Row> lastArgs = new AtomicReference<>();
    private static final AtomicReference<@Nullable PipelineOptions> lastOptions =
        new AtomicReference<>();
    private static final AtomicReference<@Nullable ClassLoader> lastClassLoader =
        new AtomicReference<>();
    private static final AtomicInteger executeCount = new AtomicInteger();

    static void reset() {
      lastArgs.set(null);
      lastOptions.set(null);
      lastClassLoader.set(null);
      executeCount.set(0);
    }

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public Schema parameters() {
      return PARAMETERS;
    }

    @Override
    public List<Row> execute(Row args, PipelineOptions options) {
      lastArgs.set(args);
      lastOptions.set(options);
      lastClassLoader.set(Thread.currentThread().getContextClassLoader());
      executeCount.incrementAndGet();
      return ImmutableList.of();
    }
  }

  /** A recording test procedure whose parameters are dates, timestamps, and collections. */
  private static class TypesProcedure implements Procedure {
    static final String NAME = "types_proc";
    static final Schema POINT = Schema.builder().addDoubleField("x").addDoubleField("y").build();
    static final Schema PARAMETERS =
        Schema.builder()
            .addLogicalTypeField("day", SqlTypes.DATE)
            .addDateTimeField("timestamp")
            .addArrayField("tags", FieldType.STRING)
            .addMapField("props", FieldType.STRING, FieldType.INT64)
            .addRowField("point", POINT)
            .addNullableLogicalTypeField("time", SqlTypes.TIME) // not supported yet
            .build();

    private static final AtomicReference<@Nullable Row> lastArgs = new AtomicReference<>();
    private static final AtomicInteger executeCount = new AtomicInteger();

    static void reset() {
      lastArgs.set(null);
      executeCount.set(0);
    }

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public Schema parameters() {
      return PARAMETERS;
    }

    @Override
    public List<Row> execute(Row args, PipelineOptions options) {
      lastArgs.set(args);
      executeCount.incrementAndGet();
      return ImmutableList.of();
    }
  }

  /** A test procedure that returns a summary, the way table maintenance procedures do. */
  private static class SummaryProcedure implements Procedure {
    static final String NAME = "summary_proc";
    static final Schema PARAMETERS =
        Schema.builder()
            .addStringField("table")
            .addInt64Field("added")
            .addInt64Field("removed")
            .build();
    static final Schema OUTPUT =
        Schema.builder().addStringField("kind").addInt64Field("file_count").build();

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public Schema parameters() {
      return PARAMETERS;
    }

    @Override
    public Schema outputSchema() {
      return OUTPUT;
    }

    @Override
    public List<Row> execute(Row args, PipelineOptions options) {
      return ImmutableList.of(
          Row.withSchema(OUTPUT).addValues("added", args.getInt64("added")).build(),
          Row.withSchema(OUTPUT).addValues("removed", args.getInt64("removed")).build());
    }
  }

  /** A test procedure whose rows don't match its declared output schema. */
  private static class BadOutputProcedure implements Procedure {
    static final String NAME = "bad_output_proc";

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public Schema parameters() {
      return Schema.of();
    }

    @Override
    public Schema outputSchema() {
      return SummaryProcedure.OUTPUT;
    }

    @Override
    public List<Row> execute(Row args, PipelineOptions options) {
      Schema wrongSchema = Schema.builder().addStringField("kind").build();
      return ImmutableList.of(Row.withSchema(wrongSchema).addValue("added").build());
    }
  }

  /** A recording test procedure with no parameters. */
  private static class NoOpProcedure implements Procedure {
    static final String NAME = "noop_proc";

    private static final AtomicInteger executeCount = new AtomicInteger();

    static void reset() {
      executeCount.set(0);
    }

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public Schema parameters() {
      return Schema.builder().build();
    }

    @Override
    public List<Row> execute(Row args, PipelineOptions options) {
      executeCount.incrementAndGet();
      return ImmutableList.of();
    }
  }
}
