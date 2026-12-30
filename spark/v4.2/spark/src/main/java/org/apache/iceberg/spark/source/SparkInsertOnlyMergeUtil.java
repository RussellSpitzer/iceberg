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
package org.apache.iceberg.spark.source;

import static org.apache.iceberg.TableProperties.MERGE_ISOLATION_LEVEL;
import static org.apache.iceberg.TableProperties.MERGE_ISOLATION_LEVEL_DEFAULT;

import java.util.List;
import org.apache.iceberg.IsolationLevel;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.write.Write;

/**
 * Connects the write of a MERGE with only NOT MATCHED clauses to the scans of its target table.
 *
 * <p>Spark plans such commands as appends rather than row-level operations, so the write does not
 * know what was read and can't detect conflicts on its own.
 */
public class SparkInsertOnlyMergeUtil {

  private SparkInsertOnlyMergeUtil() {}

  /** Enables conflict detection in the write if the table uses serializable isolation for MERGE. */
  public static void configureConflictDetection(Write write, List<Scan> targetScans) {
    List<SparkBatchQueryScan> scans =
        targetScans.stream()
            .filter(SparkBatchQueryScan.class::isInstance)
            .map(SparkBatchQueryScan.class::cast)
            .toList();

    if (write instanceof SparkWrite sparkWrite
        && !scans.isEmpty()
        && isolationLevel(scans.get(0)) == IsolationLevel.SERIALIZABLE) {
      sparkWrite.configureInsertOnlyMerge(scans);
    }
  }

  private static IsolationLevel isolationLevel(SparkBatchQueryScan scan) {
    String levelName =
        scan.table()
            .properties()
            .getOrDefault(MERGE_ISOLATION_LEVEL, MERGE_ISOLATION_LEVEL_DEFAULT);
    return IsolationLevel.fromName(levelName);
  }
}
