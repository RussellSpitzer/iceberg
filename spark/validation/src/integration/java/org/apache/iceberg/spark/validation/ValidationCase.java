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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * A SQL script with the expected result of each statement.
 *
 * <p>Results follow their statement in lines that start with {@code -->}. A line of the form {@code
 * --> since 4.0: reason} starts the result for that Spark version and later ones. A statement
 * without a result must succeed and return no rows.
 */
class ValidationCase {
  private static final String RESULT = "-->";
  private static final String SINCE = "since ";
  private static final Pattern APPLICATION_CONF =
      Pattern.compile("-- application conf (\\S+)=(\\S+)");
  private static final String TODO = "TODO";

  private final Path path;
  private final List<Statement> statements = Lists.newArrayList();

  static ValidationCase read(Path path) {
    return new ValidationCase(path);
  }

  private ValidationCase(Path path) {
    this.path = path;

    List<String> sql = Lists.newArrayList();
    for (String line : readLines(path)) {
      if (line.startsWith(RESULT)) {
        last().addResultLine(line.substring(RESULT.length()).trim());
      } else {
        sql.add(line);
        if (line.endsWith(";") && !line.startsWith("--")) {
          statements.add(new Statement(sql));
          sql = Lists.newArrayList();
        }
      }
    }

    if (sql.stream().anyMatch(line -> !line.isBlank())) {
      throw new IllegalArgumentException("Missing ; after the last statement in " + path);
    }
  }

  private Statement last() {
    if (statements.isEmpty()) {
      throw new IllegalArgumentException("Result without a statement in " + path);
    }

    return statements.get(statements.size() - 1);
  }

  /** Settings from {@code -- application conf key=value} lines, applied when Spark starts. */
  Map<String, String> applicationConf() {
    Map<String, String> conf = Maps.newHashMap();
    for (Statement statement : statements) {
      for (String line : statement.source) {
        Matcher setting = APPLICATION_CONF.matcher(line);
        if (setting.matches()) {
          conf.put(setting.group(1), setting.group(2));
        }
      }
    }

    return conf;
  }

  List<Statement> statements() {
    return statements;
  }

  void write() {
    List<String> lines = Lists.newArrayList();
    statements.forEach(statement -> statement.appendTo(lines));
    try {
      Files.write(path, lines);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static List<String> readLines(Path path) {
    try {
      return Files.readAllLines(path);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static int compareVersions(String left, String right) {
    String[] leftParts = left.split("\\.");
    String[] rightParts = right.split("\\.");
    int major = Integer.compare(Integer.parseInt(leftParts[0]), Integer.parseInt(rightParts[0]));
    return major != 0
        ? major
        : Integer.compare(Integer.parseInt(leftParts[1]), Integer.parseInt(rightParts[1]));
  }

  private record Result(String since, String reason, List<String> lines) {
    private boolean appliesTo(String version) {
      return since == null || compareVersions(since, version) <= 0;
    }
  }

  static class Statement {
    private final List<String> source;
    private final List<Result> results = Lists.newArrayList();

    private Statement(List<String> source) {
      this.source = source;
      results.add(new Result(null, null, Lists.newArrayList()));
    }

    private void addResultLine(String line) {
      if (line.startsWith(SINCE)) {
        String[] parts = line.substring(SINCE.length()).split(":", 2);
        String reason = parts.length > 1 ? parts[1].trim() : "";
        Result previous = results.get(results.size() - 1);
        if (previous.since() != null && compareVersions(previous.since(), parts[0]) >= 0) {
          throw new IllegalArgumentException("Results are not ordered by version: " + line);
        }

        results.add(new Result(parts[0], reason, Lists.newArrayList()));
      } else {
        results.get(results.size() - 1).lines().add(line);
      }
    }

    String sql() {
      String sql =
          String.join("\n", source.stream().filter(line -> !line.startsWith("--")).toList()).trim();
      return sql.substring(0, sql.length() - 1);
    }

    List<String> expected(String version) {
      return result(version).lines();
    }

    boolean isExplained(String version) {
      Result result = result(version);
      return result.since() == null
          || !(result.reason().isEmpty() || result.reason().startsWith(TODO));
    }

    void update(String version, String baseVersion, List<String> actual) {
      Result current = result(version);
      if (current.lines().equals(actual)) {
        return;
      }

      if (version.equals(baseVersion) || version.equals(current.since())) {
        current.lines().clear();
        current.lines().addAll(actual);
      } else {
        String reason = TODO + " explain why the result changed";
        results.add(results.indexOf(current) + 1, new Result(version, reason, actual));
      }

      // drop results that no longer differ from the version before
      for (int i = results.size() - 1; i > 0; i--) {
        if (results.get(i).lines().equals(results.get(i - 1).lines())) {
          results.remove(i);
        }
      }
    }

    private Result result(String version) {
      Result match = null;
      for (Result result : results) {
        if (result.appliesTo(version)) {
          match = result;
        }
      }

      return match;
    }

    private void appendTo(List<String> lines) {
      lines.addAll(source);
      for (Result result : results) {
        if (result.since() != null) {
          lines.add(String.format("%s since %s: %s", RESULT, result.since(), result.reason()));
        }

        result.lines().forEach(line -> lines.add((RESULT + " " + line).trim()));
      }
    }
  }
}
