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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

class TestUUIDPartitions {
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.UUIDType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();
  private static final UUID LOW = UUID.fromString("10000000-0000-4000-8000-000000000000");
  private static final UUID MIDDLE = UUID.fromString("60000000-0000-4000-8000-000000000000");
  private static final UUID HIGH = UUID.fromString("c0000000-0000-4000-8000-000000000000");

  @TempDir private File tableDir;

  @AfterEach
  void cleanupTables() {
    TestTables.clearTables();
  }

  @ParameterizedTest
  @FieldSource("org.apache.iceberg.TestHelpers#V3_AND_BELOW")
  void filterPartitions(int formatVersion) throws IOException {
    Table table = createTable(formatVersion, LOW, MIDDLE, HIGH);

    for (UUID value : ImmutableList.of(LOW, MIDDLE, HIGH)) {
      assertThat(scan(table, Expressions.equal("id", value))).containsExactly(value);
    }

    assertThat(scan(table, Expressions.greaterThan("id", LOW)))
        .containsExactlyInAnyOrder(MIDDLE, HIGH);
    assertThat(scan(table, Expressions.lessThan("id", HIGH)))
        .containsExactlyInAnyOrder(LOW, MIDDLE);
  }

  @ParameterizedTest
  @FieldSource("org.apache.iceberg.TestHelpers#V3_AND_BELOW")
  void deletePartitionFile(int formatVersion) throws IOException {
    Table table = createTable(formatVersion, LOW, MIDDLE, HIGH);

    table.newDelete().deleteFile(file(HIGH)).commit();

    assertThat(scan(table, Expressions.alwaysTrue())).containsExactlyInAnyOrder(LOW, MIDDLE);
  }

  @ParameterizedTest
  @FieldSource("org.apache.iceberg.TestHelpers#V3_AND_BELOW")
  void summaryIsReadableWithSignedOrder(int formatVersion) {
    Table table = createTable(formatVersion, LOW, MIDDLE, HIGH);

    ManifestFile manifest = table.currentSnapshot().allManifests(table.io()).get(0);
    ManifestFile.PartitionFieldSummary summary = manifest.partitions().get(0);
    UUID lower = Conversions.fromByteBuffer(Types.UUIDType.get(), summary.lowerBound());
    UUID upper = Conversions.fromByteBuffer(Types.UUIDType.get(), summary.upperBound());

    assertThat(ImmutableList.of(LOW, MIDDLE, HIGH)).allMatch(id -> lower.compareTo(id) <= 0);
    assertThat(ImmutableList.of(LOW, MIDDLE, HIGH)).allMatch(id -> upper.compareTo(id) >= 0);
  }

  @ParameterizedTest
  @FieldSource("org.apache.iceberg.TestHelpers#V3_AND_BELOW")
  void partitionsWithSameHighBits(int formatVersion) throws IOException {
    UUID first = new UUID(1L, 5L);
    UUID second = new UUID(1L, 0xF000000000000000L);
    UUID third = new UUID(2L, 0x8000000000000001L);
    UUID fourth = new UUID(2L, 7L);
    Table table = createTable(formatVersion, first, second, third, fourth);

    for (UUID value : ImmutableList.of(first, second, third, fourth)) {
      assertThat(scan(table, Expressions.equal("id", value))).containsExactly(value);
      assertThat(scan(table, Expressions.in("id", value, LOW))).containsExactly(value);
    }

    assertThat(scan(table, Expressions.lessThan("id", second))).containsExactly(first);
    assertThat(scan(table, Expressions.lessThanOrEqual("id", first))).containsExactly(first);
    assertThat(scan(table, Expressions.greaterThan("id", fourth))).containsExactly(third);
    assertThat(scan(table, Expressions.greaterThanOrEqual("id", third))).containsExactly(third);

    table.newDelete().deleteFile(file(first)).deleteFile(file(third)).commit();
    assertThat(scan(table, Expressions.alwaysTrue())).containsExactlyInAnyOrder(second, fourth);
  }

  private Table createTable(int formatVersion, UUID... ids) {
    Table table = TestTables.create(tableDir, "uuids", SCHEMA, SPEC, formatVersion);
    AppendFiles append = table.newAppend();
    for (UUID id : ids) {
      append.appendFile(file(id));
    }

    append.commit();
    return table;
  }

  private static DataFile file(UUID id) {
    PartitionData partition = new PartitionData(SPEC.partitionType());
    partition.set(0, id);
    return DataFiles.builder(SPEC)
        .withPath("/path/to/" + id + ".parquet")
        .withFileSizeInBytes(10)
        .withPartition(partition)
        .withRecordCount(1)
        .build();
  }

  private static List<UUID> scan(Table table, Expression filter) throws IOException {
    List<UUID> partitions = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().filter(filter).planFiles()) {
      tasks.forEach(task -> partitions.add(task.file().partition().get(0, UUID.class)));
    }

    return partitions;
  }
}
