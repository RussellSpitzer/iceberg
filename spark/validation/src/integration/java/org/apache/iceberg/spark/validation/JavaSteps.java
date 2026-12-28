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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameWriterV2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import scala.collection.JavaConverters;

/**
 * Runs the steps of a case that use the Java API instead of SQL.
 *
 * <p>A step has the form {@code JAVA <step> <table> [OPTIONS (key=value, ...)] [ON condition] [AS
 * query]}.
 */
class JavaSteps {
  private static final Pattern STEP =
      Pattern.compile(
          "JAVA (\\w+) (\\S+)(?:\\s+OPTIONS \\((.*?)\\))?(?:\\s+ON (.*?))?(?:\\s+AS (.*))?",
          Pattern.DOTALL);

  // DataFrames that a case defines first and reads after the table changed
  private static final Map<String, Dataset<Row>> DEFINED = Maps.newHashMap();

  private JavaSteps() {}

  static boolean isStep(String statement) {
    return statement.startsWith("JAVA ");
  }

  static List<Row> run(SparkSession spark, String statement) throws Exception {
    Matcher step = STEP.matcher(statement);
    if (!step.matches()) {
      throw new IllegalArgumentException("Invalid step: " + statement);
    }

    String table = step.group(2);
    Map<String, String> options = parseOptions(step.group(3));
    if (step.group(1).equals("parameters")) {
      return parameters(spark, step.group(5), options);
    }

    Column condition = step.group(4) != null ? functions.expr(step.group(4)) : null;
    Dataset<Row> query = step.group(5) != null ? spark.sql(step.group(5)) : null;

    switch (step.group(1)) {
      case "load":
        return spark.read().format("iceberg").options(options).load(table).collectAsList();
      case "table":
        return spark.read().options(options).table(table).collectAsList();
      case "save":
        query.write().format("iceberg").options(options).mode(mode(options)).save(table);
        return List.of();
      case "saveAsTable":
        query.write().format("iceberg").options(options).mode(mode(options)).saveAsTable(table);
        return List.of();
      case "insertInto":
        query.write().options(options).mode(mode(options)).insertInto(table);
        return List.of();
      case "append":
        writeTo(query, table, options).append();
        return List.of();
      case "overwrite":
        writeTo(query, table, options).overwrite(condition);
        return List.of();
      case "overwritePartitions":
        writeTo(query, table, options).overwritePartitions();
        return List.of();
      case "create":
        writeTo(query, table, options)
            .using("iceberg")
            .tableProperty("created-by", "java")
            .partitionedBy(
                functions.col(query.columns()[0]),
                JavaConverters.asScalaBuffer(List.<Column>of()).toSeq())
            .create();
        return List.of();
      case "replace":
        writeTo(query, table, options).using("iceberg").replace();
        return List.of();
      case "createOrReplace":
        writeTo(query, table, options).using("iceberg").createOrReplace();
        return List.of();
      case "mergeInto":
        mergeInto(query, table, condition);
        return List.of();
      case "stream":
        stream(spark, table, options);
        return List.of();
      case "foreachBatch":
        foreachBatch(spark, table, options);
        return List.of();
      case "define":
        DEFINED.put(table, query);
        return List.of();
      case "collect":
        return DEFINED.get(table).collectAsList();
      case "catalog":
        return catalog(spark, table);
      case "addColumn":
        addColumn(Spark3Util.loadIcebergTable(spark, table), options);
        return List.of();
      case "deleteFile":
        deleteFile(Path.of(table));
        return List.of();
      case "requests":
        return spark
            .createDataset(MockRestCatalog.takeRequests(), Encoders.STRING())
            .toDF()
            .collectAsList();
      case "fileHeaders":
        return fileHeaders(spark, table);
      case "metrics":
        return metrics(spark, query);
      case "listFiles":
        return listFiles(spark, table);
      case "copyMetadata":
        copyMetadata(spark, table, options);
        return List.of();
      case "deleteWhereEqual":
        ForeignFiles.deleteWhereEqual(Spark3Util.loadIcebergTable(spark, table), options);
        return List.of();
      case "appendAvroEnums":
        ForeignFiles.appendAvroEnums(Spark3Util.loadIcebergTable(spark, table));
        return List.of();
      case "openStreams":
        return spark.sql("SELECT '" + TrackingFileIO.takeStreams() + "'").collectAsList();
      case "writeFile":
        Path file = Path.of(table);
        Files.writeString(file, options.get("text"));
        deleteChecksum(file);
        return List.of();
      case "sleep":
        Thread.sleep(Long.parseLong(table));
        return List.of();
      case "action":
        return action(spark, table, options);
      default:
        throw new IllegalArgumentException("Unknown step: " + step.group(1));
    }
  }

  /** Adds a column with a type or a default that Spark SQL does not support in every version. */
  private static void addColumn(Table table, Map<String, String> options) {
    String name = options.get("type");
    if (options.containsKey("precision")) {
      name = String.format("%s(%s, %s)", name, options.get("precision"), options.get("scale"));
    }

    Type type = Types.fromPrimitiveString(name);
    UpdateSchema update = table.updateSchema();
    if (options.containsKey("default")) {
      Object value = Conversions.fromPartitionString(type, options.get("default"));
      update.addColumn(options.get("name"), type, null, Expressions.lit(value)).commit();
    } else {
      update.addColumn(options.get("name"), type).commit();
    }
  }

  private static void deleteFile(Path file) throws IOException {
    Files.delete(file);
    deleteChecksum(file);
  }

  /** Deletes the checksum that Hadoop wrote for the old content of a file. */
  private static void deleteChecksum(Path file) throws IOException {
    Files.deleteIfExists(file.resolveSibling("." + file.getFileName() + ".crc"));
  }

  private static Map<String, String> parseOptions(String options) {
    Map<String, String> parsed = Maps.newHashMap();
    if (options != null) {
      for (String option : options.split(",\\s*")) {
        String[] parts = option.split("=", 2);
        parsed.put(parts[0], parts[1]);
      }
    }

    return parsed;
  }

  private static SaveMode mode(Map<String, String> options) {
    String mode = options.getOrDefault("mode", "append").toLowerCase(Locale.ROOT);
    return mode.equals("overwrite") ? SaveMode.Overwrite : SaveMode.Append;
  }

  private static DataFrameWriterV2<Row> writeTo(
      Dataset<Row> query, String table, Map<String, String> options) {
    return query.writeTo(table).options(options);
  }

  /** Dataset.mergeInto was added in Spark 4.0, so it cannot be called directly. */
  private static void mergeInto(Dataset<Row> query, String table, Column condition)
      throws Exception {
    Object writer =
        Dataset.class
            .getMethod("mergeInto", String.class, Column.class)
            .invoke(query, table, condition);
    Object matched = writer.getClass().getMethod("whenMatched").invoke(writer);
    writer = matched.getClass().getMethod("updateAll").invoke(matched);
    Object notMatched = writer.getClass().getMethod("whenNotMatched").invoke(writer);
    writer = notMatched.getClass().getMethod("insertAll").invoke(notMatched);
    writer.getClass().getMethod("merge").invoke(writer);
  }

  private static void stream(SparkSession spark, String source, Map<String, String> options)
      throws Exception {
    Map<String, String> readOptions = Maps.newHashMap(options);
    String target = readOptions.remove("to");
    String path = readOptions.remove("path");
    String checkpoint = readOptions.remove("checkpoint");
    String outputMode = readOptions.remove("output-mode");

    Dataset<Row> input = spark.readStream().format("iceberg").options(readOptions).load(source);
    if ("complete".equals(outputMode)) {
      input = input.groupBy().count();
    }

    DataStreamWriter<Row> writer =
        input
            .writeStream()
            .format("iceberg")
            .outputMode(outputMode != null ? outputMode : "append")
            .option("checkpointLocation", checkpoint)
            .option("fanout-enabled", "true")
            .trigger(Trigger.AvailableNow());
    StreamingQuery query = path != null ? writer.start(path) : writer.toTable(target);
    query.awaitTermination();
  }

  /** Merges every batch of a stream into a table by its id column. */
  private static void foreachBatch(SparkSession spark, String source, Map<String, String> options)
      throws Exception {
    VoidFunction2<Dataset<Row>, Long> merge =
        (batch, batchId) -> {
          batch.createOrReplaceTempView("updates");
          batch
              .sparkSession()
              .sql(
                  "MERGE INTO "
                      + options.get("to")
                      + " t USING updates s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *"
                      + " WHEN NOT MATCHED THEN INSERT *");
        };
    spark
        .readStream()
        .format("iceberg")
        .option("streaming-max-files-per-micro-batch", "1")
        .load(source)
        .writeStream()
        .option("checkpointLocation", options.get("checkpoint"))
        .trigger(Trigger.AvailableNow())
        .foreachBatch(merge)
        .start()
        .awaitTermination();
  }

  /** Binds options named 1, 2, ... to positional parameters and other options by name. */
  private static List<Row> parameters(SparkSession spark, String sql, Map<String, String> options) {
    Map<String, Object> named = Maps.newHashMap();
    options.forEach(
        (name, value) -> named.put(name, value.matches("\\d+") ? Integer.valueOf(value) : value));
    if (!named.containsKey("1")) {
      return spark.sql(sql, named).collectAsList();
    }

    Object[] positional = new Object[named.size()];
    named.forEach((position, value) -> positional[Integer.parseInt(position) - 1] = value);
    return spark.sql(sql, positional).collectAsList();
  }

  private static List<Row> catalog(SparkSession spark, String name) throws Exception {
    List<String> lines = Lists.newArrayList();
    lines.add("exists: " + spark.catalog().tableExists(name));
    if (spark.catalog().tableExists(name)) {
      lines.add("type: " + spark.catalog().getTable(name).tableType());
      spark
          .catalog()
          .listColumns(name)
          .collectAsList()
          .forEach(
              column ->
                  lines.add(
                      String.format(
                          "column: %s %s, partition %s",
                          column.name(), column.dataType(), column.isPartition())));
    }

    return spark.createDataset(lines, Encoders.STRING()).toDF().collectAsList();
  }

  /** Returns the first bytes of each kind of file, which show whether the file is encrypted. */
  private static List<Row> fileHeaders(SparkSession spark, String name) throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, name);
    Set<String> headers = Sets.newTreeSet();
    for (Row file :
        spark.sql("SELECT content, file_path FROM " + name + ".all_files").collectAsList()) {
      headers.add("content " + file.getInt(0) + ": " + header(table, file.getString(1)));
    }

    for (Row manifest : spark.sql("SELECT path FROM " + name + ".manifests").collectAsList()) {
      headers.add("manifest: " + header(table, manifest.getString(0)));
    }

    headers.add("manifest list: " + header(table, table.currentSnapshot().manifestListLocation()));
    return spark
        .createDataset(Lists.newArrayList(headers), Encoders.STRING())
        .toDF()
        .collectAsList();
  }

  private static String header(Table table, String location) throws IOException {
    try (InputStream stream = table.io().newInputFile(location).newStream()) {
      byte[] header = stream.readNBytes(4);
      return new String(header, StandardCharsets.US_ASCII).replaceAll("[^A-Za-z0-9]", ".");
    }
  }

  /** Runs the query and returns the Spark UI metrics of its Iceberg scans and writes. */
  private static List<Row> metrics(SparkSession spark, Dataset<Row> query) {
    query.collectAsList();
    Map<String, Long> metrics = Maps.newTreeMap();
    PlanMetrics.collect(query.queryExecution().executedPlan(), metrics);
    boolean hasScanDuration = metrics.getOrDefault("scan.scanDuration", 0L) > 0;
    // times and sizes differ between runs and file format versions
    metrics.keySet().removeIf(name -> name.matches("(?i).*(duration|size|bytes|time).*"));
    List<String> lines = Lists.newArrayList();
    metrics.forEach(
        (name, value) -> {
          if (value != 0) {
            lines.add(name + "=" + value);
          }
        });
    int nonZero = lines.size();
    if (hasScanDuration) {
      lines.add("scan.scanDuration is set");
    }

    lines.add((metrics.size() - nonZero) + " other metrics are 0");
    return spark.createDataset(lines, Encoders.STRING()).toDF().collectAsList();
  }

  /** Counts the files under a directory by extension. */
  private static List<Row> listFiles(SparkSession spark, String directory) throws IOException {
    Map<String, Integer> counts = Maps.newTreeMap();
    try (Stream<Path> files = Files.walk(Path.of(directory))) {
      files
          .filter(Files::isRegularFile)
          .map(file -> file.getFileName().toString())
          .filter(name -> !name.endsWith(".crc"))
          .map(name -> name.contains(".") ? name.substring(name.lastIndexOf('.')) : "no extension")
          .forEach(extension -> counts.merge(extension, 1, Integer::sum));
    }

    List<String> lines =
        counts.entrySet().stream().map(file -> file.getKey() + " x" + file.getValue()).toList();
    return spark.createDataset(lines, Encoders.STRING()).toDF().collectAsList();
  }

  /** Copies the metadata file of a table with changes that Spark could not make itself. */
  private static void copyMetadata(SparkSession spark, String name, Map<String, String> options)
      throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, name);
    String metadata = ((HasTableOperations) table).operations().current().metadataFileLocation();
    String json = Files.readString(Path.of(metadata.replaceFirst("^file:", "")));
    String changed = json.replace(options.get("replace"), options.get("with"));
    if (changed.equals(json)) {
      throw new IllegalArgumentException("Nothing to replace in " + metadata);
    }

    Path target = Path.of(options.get("to"));
    Files.createDirectories(target.getParent());
    Files.writeString(target, changed);
  }

  private static List<Row> action(SparkSession spark, String name, Map<String, String> options)
      throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, options.get("table"));
    SparkActions actions = SparkActions.get(spark);
    long result;
    switch (name) {
      case "rewriteDataFiles":
        result =
            actions
                .rewriteDataFiles(table)
                .option("min-input-files", "2")
                .execute()
                .rewrittenDataFilesCount();
        break;
      case "sortDataFiles":
        result =
            actions
                .rewriteDataFiles(table)
                .zOrder("id", "data")
                .option("rewrite-all", "true")
                .execute()
                .rewrittenDataFilesCount();
        break;
      case "expireSnapshots":
        result =
            actions
                .expireSnapshots(table)
                .expireOlderThan(System.currentTimeMillis())
                .retainLast(1)
                .execute()
                .deletedManifestListsCount();
        break;
      case "deleteReachableFiles":
        String metadata =
            ((HasTableOperations) table).operations().current().metadataFileLocation();
        result =
            actions.deleteReachableFiles(metadata).io(table.io()).execute().deletedDataFilesCount();
        break;
      default:
        throw new IllegalArgumentException("Unknown action: " + name);
    }

    return spark.sql("SELECT " + result).collectAsList();
  }
}
