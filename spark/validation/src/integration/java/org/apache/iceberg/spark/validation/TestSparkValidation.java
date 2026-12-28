/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.validation;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.validation.ValidationCase.Statement;
import org.apache.spark.SparkThrowable;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import scala.Tuple2;

public class TestSparkValidation {
  private static final String VERSION = System.getProperty("validation.spark-version");
  private static final String BASE_VERSION = System.getProperty("validation.base-version");
  private static final Path CASES = Path.of(System.getProperty("validation.cases-dir"));
  private static final String CASE_FILTER = System.getProperty("validation.cases", ".*");
  private static final boolean UPDATE = Boolean.getBoolean("validation.update");
  private static final Pattern PLAN_NODE =
      Pattern.compile("^[\\s:+-]*(?:\\*\\s*(?:\\(\\d+\\)\\s*)?)?([A-Z]\\w+)(.*)$");
  private static final Pattern SCAN_FILTERS =
      Pattern.compile("\\bfilters=(.*?), (?:runtimeFilters|groupedBy)=");
  private static final Pattern LET = Pattern.compile("LET (\\w+) = (.*)", Pattern.DOTALL);
  private static final String UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
  // values that differ between runs, in the order they are masked
  private static final Map<Pattern, String> MASKS =
      ImmutableMap.of(
          Pattern.compile("\\d{5}-\\d+-" + UUID + "(-\\d+)?-\\d{5}"), "<file>",
          Pattern.compile(UUID), "<uuid>",
          Pattern.compile("\\b\\d{16,19}\\b"), "<id>",
          Pattern.compile("\\b1[789]\\d{11}\\b"), "<ms>");

  private static SparkSession spark = null;

  @TempDir private static Path warehouse;

  @TempDir private Path temp;

  @BeforeAll
  static void startSpark() {
    startSpark(Map.of());
  }

  private static void startSpark(Map<String, String> applicationConf) {
    SparkSession.Builder builder =
        SparkSession.builder()
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "localhost")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.datetime.java8API.enabled", "true")
            .config("spark.sql.shuffle.partitions", "4")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.warehouse.dir", warehouse.toString())
            .config(
                "spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
            .config("spark.sql.catalog.spark_catalog.type", "hive")
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                "jdbc:derby:memory:validation;create=true")
            .config("spark.hadoop.datanucleus.schema.autoCreateAll", "true")
            .config("spark.hadoop.hive.metastore.schema.verification", "false")
            .config("spark.hadoop.iceberg.engine.hive.lock-enabled", "false")
            .enableHiveSupport();
    applicationConf.forEach(builder::config);
    spark = builder.getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    if (spark != null) {
      spark.stop();
    }
  }

  static Stream<String> cases() throws IOException {
    try (Stream<Path> files = Files.list(CASES)) {
      return files
          .map(file -> file.getFileName().toString())
          .filter(name -> name.replace(".sql", "").matches(CASE_FILTER))
          .sorted()
          .toList()
          .stream();
    }
  }

  @ParameterizedTest
  @MethodSource("cases")
  void resultsMatch(String name) {
    ValidationCase validationCase = ValidationCase.read(CASES.resolve(name));
    if (validationCase.applicationConf().isEmpty()) {
      run(validationCase);
      return;
    }

    // settings that Spark only reads at startup need another application
    stopSpark();
    startSpark(validationCase.applicationConf());
    try {
      run(validationCase);
    } finally {
      stopSpark();
      startSpark();
    }
  }

  private void run(ValidationCase validationCase) {
    // a new session has its own catalog, so cases cannot see each other's tables or settings
    SparkSession session = spark.newSession();
    SparkSession.setActiveSession(session);
    configureCatalogs(session);
    ConcurrentStatement.register(session);
    MockRestCatalog.takeRequests();
    Map<String, String> variables = Maps.newHashMap();
    variables.put("tmp", temp.toString());

    List<String> problems = Lists.newArrayList();
    for (Statement statement : validationCase.statements()) {
      List<String> actual = run(session, statement.sql(), variables);
      if (UPDATE) {
        statement.update(VERSION, BASE_VERSION, actual);
      } else if (!statement.expected(VERSION).equals(actual)) {
        problems.add(
            String.format(
                "%s%n  expected: %s%n  actual:   %s",
                statement.sql(), statement.expected(VERSION), actual));
      } else if (!statement.isExplained(VERSION)) {
        problems.add(statement.sql() + "\n  has a changed result without a reason");
      }
    }

    if (UPDATE) {
      validationCase.write();
    }

    assertThat(problems).as("Results on Spark %s that need attention", VERSION).isEmpty();
  }

  private void configureCatalogs(SparkSession session) {
    RuntimeConfig conf = session.conf();
    // the default catalog supports views and keeps everything in memory
    conf.set("spark.sql.catalog.validation", "org.apache.iceberg.spark.SparkCatalog");
    conf.set(
        "spark.sql.catalog.validation.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog");
    conf.set("spark.sql.defaultCatalog", "validation");
    // a catalog with real files, for procedures that list or copy them
    conf.set("spark.sql.catalog.files", "org.apache.iceberg.spark.SparkCatalog");
    conf.set("spark.sql.catalog.files.type", "hadoop");
    conf.set("spark.sql.catalog.files.warehouse", temp.resolve("files").toString());
    // a REST catalog without a server, for the requests that Spark causes
    conf.set("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog");
    conf.set("spark.sql.catalog.rest.catalog-impl", MockRestCatalog.class.getName());
    conf.set("spark.sql.catalog.rest.uri", temp.toString());
    conf.set("spark.sql.catalog.rest.encryption.kms-impl", MockKeyClient.class.getName());
    session.sql("CREATE NAMESPACE db");
    session.sql("USE db");
  }

  private List<String> run(SparkSession session, String statement, Map<String, String> variables) {
    String sql = statement;
    for (Map.Entry<String, String> variable : variables.entrySet()) {
      sql = sql.replace("${" + variable.getKey() + "}", variable.getValue());
    }

    List<String> result;
    try {
      if (ConcurrentStatement.isConcurrent(sql)) {
        // use another session with its own table cache, like a second application
        SparkSession other = spark.newSession();
        configureCatalogs(other);
        SparkSession.setActiveSession(session);
        ConcurrentStatement.store(other, sql);
        return List.of();
      }

      Matcher let = LET.matcher(sql);
      if (let.matches()) {
        Row value = session.sql(let.group(2)).collectAsList().get(0);
        variables.put(let.group(1), format(value.get(0)));
        return List.of();
      }

      List<Row> rows =
          JavaSteps.isStep(sql) ? JavaSteps.run(session, sql) : session.sql(sql).collectAsList();
      if (sql.toUpperCase(Locale.ROOT).startsWith("EXPLAIN")) {
        result = List.of(planNodes(rows.get(0).getString(0)));
      } else {
        result = rows.stream().map(TestSparkValidation::formatRow).toList();
      }

      ConcurrentStatement.checkConsumed();
    } catch (Exception e) {
      ConcurrentStatement.clear();
      result = List.of(formatError(e));
    }

    // locations and generated IDs differ between runs
    String tmp = variables.get("tmp");
    return result.stream()
        .map(line -> line.replace(tmp, "${tmp}").replace(warehouse.toString(), "${warehouse}"))
        .map(TestSparkValidation::mask)
        .map(line -> line.replace("Owner | " + System.getProperty("user.name"), "Owner | <user>"))
        .sorted()
        .flatMap(String::lines)
        .map(String::strip)
        .toList();
  }

  private static String mask(String line) {
    String masked = line;
    for (Map.Entry<Pattern, String> mask : MASKS.entrySet()) {
      masked = mask.getKey().matcher(masked).replaceAll(mask.getValue());
    }

    return masked;
  }

  /** Reduces a plan to operator names and pushed filters, which are stable between runs. */
  private static String planNodes(String plan) {
    List<String> nodes = Lists.newArrayList();
    for (String line : plan.split("\n")) {
      Matcher node = PLAN_NODE.matcher(line);
      if (node.matches() && !node.group(1).equals("AdaptiveSparkPlan")) {
        Matcher filters = SCAN_FILTERS.matcher(node.group(2));
        nodes.add(node.group(1) + (filters.find() ? "[" + filters.group(1) + "]" : ""));
      }
    }

    return String.join(" < ", nodes);
  }

  private static String formatError(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof SparkThrowable) {
        String condition = ((SparkThrowable) cause).getErrorClass();
        // these conditions hide the actual problem
        if (condition != null
            && !condition.equals("STREAM_FAILED")
            && !condition.startsWith("_LEGACY_ERROR")) {
          return "error " + condition;
        }
      }
    }

    Throwable root = error;
    while (root.getCause() != null) {
      root = root.getCause();
    }

    String message = String.valueOf(root.getMessage()).lines().findFirst().orElse("");
    return String.format("error %s: %s", root.getClass().getSimpleName(), message);
  }

  private static String formatRow(Row row) {
    return Stream.iterate(0, i -> i < row.length(), i -> i + 1)
        .map(i -> isFileSize(row, i) ? "<bytes>" : format(row.get(i)))
        .collect(Collectors.joining(" | "));
  }

  /** File sizes depend on the Parquet, ORC and Avro versions that Spark brings. */
  private static boolean isFileSize(Row row, int column) {
    return row.schema() != null && row.schema().fieldNames()[column].matches(".*bytes(_count)?");
  }

  private static String format(Object value) {
    if (value instanceof Row) {
      return "{" + formatRow((Row) value).replace(" | ", ", ") + "}";
    } else if (value instanceof scala.collection.Map) {
      return elements((scala.collection.Iterable<?>) value)
          .sorted()
          .collect(Collectors.joining(", ", "{", "}"));
    } else if (value instanceof scala.collection.Iterable) {
      return elements((scala.collection.Iterable<?>) value)
          .collect(Collectors.joining(", ", "[", "]"));
    } else if (value instanceof Tuple2) {
      Tuple2<?, ?> entry = (Tuple2<?, ?>) value;
      return format(entry._1()) + "=" + format(entry._2());
    } else if (value instanceof byte[]) {
      return "0x" + HexFormat.of().formatHex((byte[]) value);
    }

    return String.valueOf(value);
  }

  private static Stream<String> elements(scala.collection.Iterable<?> values) {
    List<String> elements = Lists.newArrayList();
    scala.collection.Iterator<?> iterator = values.iterator();
    while (iterator.hasNext()) {
      elements.add(format(iterator.next()));
    }

    return elements.stream();
  }
}
