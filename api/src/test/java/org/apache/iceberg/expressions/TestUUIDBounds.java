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
package org.apache.iceberg.expressions;

import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.notEqual;
import static org.apache.iceberg.expressions.Expressions.notIn;
import static org.apache.iceberg.expressions.Expressions.notNull;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestHelpers.TestDataFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestUUIDBounds {
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.UUIDType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();

  private static final UUID UUID_10 = UUID.fromString("10000000-0000-4000-8000-000000000000");
  private static final UUID UUID_40 = UUID.fromString("40000000-0000-4000-8000-000000000000");
  private static final UUID UUID_60 = UUID.fromString("60000000-0000-4000-8000-000000000000");
  private static final UUID UUID_80 = UUID.fromString("80000000-0000-4000-8000-000000000000");
  private static final UUID UUID_C0 = UUID.fromString("c0000000-0000-4000-8000-000000000000");
  private static final UUID UUID_F0 = UUID.fromString("f0000000-0000-4000-8000-000000000000");

  @Test
  public void testInclusiveEvaluators() {
    assertMayMatch(UUID_40, UUID_C0, equal("id", UUID_40), true);
    assertMayMatch(UUID_40, UUID_C0, equal("id", UUID_80), true);
    assertMayMatch(UUID_40, UUID_C0, equal("id", UUID_10), false);
    assertMayMatch(UUID_40, UUID_C0, equal("id", UUID_F0), false);
    assertMayMatch(UUID_40, UUID_C0, in("id", UUID_10, UUID_80), true);
    assertMayMatch(UUID_40, UUID_C0, in("id", UUID_10, UUID_F0), false);
    assertMayMatch(UUID_40, UUID_C0, lessThan("id", UUID_60), true);
    assertMayMatch(UUID_40, UUID_C0, lessThan("id", UUID_10), false);
    assertMayMatch(UUID_40, UUID_C0, lessThanOrEqual("id", UUID_F0), true);
    assertMayMatch(UUID_40, UUID_C0, greaterThan("id", UUID_60), true);
    assertMayMatch(UUID_40, UUID_C0, greaterThan("id", UUID_F0), false);
    assertMayMatch(UUID_40, UUID_C0, greaterThanOrEqual("id", UUID_10), true);
  }

  @Test
  public void testInclusiveEvaluatorsWithSignedBounds() {
    // the signed order of the bounds is C0, 40
    for (UUID value : ImmutableList.of(UUID_10, UUID_40, UUID_60, UUID_C0, UUID_F0)) {
      assertMayMatch(UUID_C0, UUID_40, equal("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, notEqual("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, lessThan("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, lessThanOrEqual("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, greaterThan("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, greaterThanOrEqual("id", value), true);
      assertMayMatch(UUID_C0, UUID_40, in("id", value, UUID_80), true);
      assertMayMatch(UUID_C0, UUID_40, notIn("id", value, UUID_80), true);
    }

    assertMayMatch(UUID_C0, UUID_40, notNull("id"), true);
  }

  @Test
  public void testStrictMetricsEvaluator() {
    assertMustMatch(UUID_40, UUID_C0, lessThan("id", UUID_F0), true);
    assertMustMatch(UUID_40, UUID_C0, lessThan("id", UUID_60), false);
    assertMustMatch(UUID_40, UUID_C0, greaterThan("id", UUID_10), true);
    assertMustMatch(UUID_40, UUID_C0, greaterThan("id", UUID_80), false);
    assertMustMatch(UUID_40, UUID_C0, notEqual("id", UUID_80), false);
    assertMustMatch(UUID_40, UUID_C0, notEqual("id", UUID_F0), true);
    assertMustMatch(UUID_40, UUID_C0, notIn("id", UUID_10, UUID_F0), true);
  }

  @Test
  public void testStrictMetricsEvaluatorWithSignedBounds() {
    for (UUID value : ImmutableList.of(UUID_10, UUID_40, UUID_60, UUID_C0, UUID_F0)) {
      assertMustMatch(UUID_C0, UUID_40, equal("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, notEqual("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, lessThan("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, lessThanOrEqual("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, greaterThan("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, greaterThanOrEqual("id", value), false);
      assertMustMatch(UUID_C0, UUID_40, in("id", value, UUID_80), false);
      assertMustMatch(UUID_C0, UUID_40, notIn("id", value, UUID_80), false);
    }
  }

  @Test
  public void testBoundsWithHiddenValues() {
    // bounds merged in signed order may be missing values on the other side of the sign boundary
    assertFileMayMatch(UUID_10, UUID_60, greaterThan("id", UUID_80), true);
    assertFileMayMatch(UUID_10, UUID_60, greaterThanOrEqual("id", UUID_80), true);
    assertMustMatch(UUID_10, UUID_60, lessThan("id", UUID_80), false);
    assertMustMatch(UUID_10, UUID_60, lessThanOrEqual("id", UUID_80), false);

    assertFileMayMatch(UUID_80, UUID_F0, lessThan("id", UUID_60), true);
    assertFileMayMatch(UUID_80, UUID_F0, lessThanOrEqual("id", UUID_60), true);
    assertMustMatch(UUID_80, UUID_F0, greaterThan("id", UUID_60), false);
    assertMustMatch(UUID_80, UUID_F0, greaterThanOrEqual("id", UUID_60), false);

    // files are still pruned by values on the same side
    assertFileMayMatch(UUID_40, UUID_60, lessThan("id", UUID_10), false);
    assertFileMayMatch(UUID_40, UUID_60, equal("id", UUID_10), false);
    assertMustMatch(UUID_40, UUID_60, greaterThan("id", UUID_10), true);
    assertMustMatch(UUID_40, UUID_60, notEqual("id", UUID_10), true);
  }

  @Test
  public void testBoundsWithSameHighBits() {
    UUID hidden = new UUID(1L, 5L);
    UUID lower = new UUID(1L, 0x8000000000000001L);
    UUID upper = new UUID(2L, 0x8000000000000001L);

    assertMayMatch(lower, upper, equal("id", hidden), true);
    assertMayMatch(lower, upper, in("id", hidden, UUID_10), true);
    assertMayMatch(lower, upper, lessThanOrEqual("id", hidden), true);
    assertMustMatch(lower, upper, greaterThan("id", hidden), false);
    assertMustMatch(lower, upper, notEqual("id", hidden), false);
    assertMustMatch(lower, upper, notIn("id", hidden, UUID_10), false);
  }

  @Test
  public void testMinMaxAggregates() {
    AggregateEvaluator evaluator = minMaxEvaluator();
    evaluator.update(file(UUID_10, UUID_40));
    evaluator.update(file(UUID_80, UUID_F0));
    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, UUID.class)).isEqualTo(UUID_10);
    assertThat(evaluator.result().get(1, UUID.class)).isEqualTo(UUID_F0);
  }

  @Test
  public void testMinMaxAggregatesWithSignedBounds() {
    AggregateEvaluator evaluator = minMaxEvaluator();
    evaluator.update(file(UUID_C0, UUID_40));
    assertThat(evaluator.allAggregatorsValid()).isFalse();
  }

  private static AggregateEvaluator minMaxEvaluator() {
    return AggregateEvaluator.create(
        SCHEMA, ImmutableList.of(Expressions.min("id"), Expressions.max("id")));
  }

  private static void assertMayMatch(UUID lower, UUID upper, Expression expr, boolean expected) {
    assertFileMayMatch(lower, upper, expr, expected);
    assertThat(ManifestEvaluator.forRowFilter(expr, SPEC, true).eval(manifest(lower, upper)))
        .as("Manifest with bounds [%s, %s] may match %s", lower, upper, expr)
        .isEqualTo(expected);
  }

  private static void assertFileMayMatch(
      UUID lower, UUID upper, Expression expr, boolean expected) {
    assertThat(new InclusiveMetricsEvaluator(SCHEMA, expr).eval(file(lower, upper)))
        .as("File with bounds [%s, %s] may match %s", lower, upper, expr)
        .isEqualTo(expected);
  }

  private static void assertMustMatch(UUID lower, UUID upper, Expression expr, boolean expected) {
    assertThat(new StrictMetricsEvaluator(SCHEMA, expr).eval(file(lower, upper)))
        .as("File with bounds [%s, %s] must match %s", lower, upper, expr)
        .isEqualTo(expected);
  }

  private static DataFile file(UUID lower, UUID upper) {
    return new TestDataFile(
        "file.parquet",
        Row.of(),
        10,
        ImmutableMap.of(1, 10L),
        ImmutableMap.of(1, 0L),
        null,
        ImmutableMap.of(1, toBuffer(lower)),
        ImmutableMap.of(1, toBuffer(upper)));
  }

  private static ManifestFile manifest(UUID lower, UUID upper) {
    List<ManifestFile.PartitionFieldSummary> summaries =
        ImmutableList.of(new TestHelpers.TestFieldSummary(false, toBuffer(lower), toBuffer(upper)));
    return new TestHelpers.TestManifestFile("manifest.avro", 1024, 0, 1L, 2, 0, 0, summaries, null);
  }

  private static ByteBuffer toBuffer(UUID value) {
    return Conversions.toByteBuffer(Types.UUIDType.get(), value);
  }
}
