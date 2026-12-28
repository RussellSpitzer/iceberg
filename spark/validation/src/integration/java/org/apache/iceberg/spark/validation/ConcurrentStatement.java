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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;

/**
 * Commits a statement while the next one runs.
 *
 * <p>{@code CONCURRENTLY <statement>} only stores the statement. It runs when the next statement
 * evaluates {@code run_concurrent(id)}, which is after Spark has planned the read of the target
 * table and before it commits the write. It uses its own session, so the target has to be in a
 * catalog that sessions share, such as {@code files}.
 */
class ConcurrentStatement {
  private static final String PREFIX = "CONCURRENTLY ";
  private static final String FUNCTION = "run_concurrent";
  private static final AtomicReference<Runnable> PENDING = new AtomicReference<>();

  private ConcurrentStatement() {}

  static void register(SparkSession spark) {
    clear();
    UDF1<Integer, Integer> function =
        id -> {
          runPending();
          return id;
        };
    spark.udf().register(FUNCTION, function, DataTypes.IntegerType);
  }

  static boolean isConcurrent(String statement) {
    return statement.startsWith(PREFIX);
  }

  static void store(SparkSession spark, String statement) {
    String sql = statement.substring(PREFIX.length());
    PENDING.set(
        () -> {
          SparkSession.setActiveSession(spark);
          spark.sql(sql).collectAsList();
        });
  }

  /** Fails if the statement never evaluated the function, because nothing ran concurrently then. */
  static void checkConsumed() {
    if (PENDING.getAndSet(null) != null) {
      throw new IllegalStateException("The concurrent statement did not run");
    }
  }

  static void clear() {
    PENDING.set(null);
  }

  private static void runPending() {
    Runnable statement = PENDING.getAndSet(null);
    if (statement != null) {
      // a new thread does not inherit the task context of the running query
      CompletableFuture.runAsync(statement).join();
    }
  }
}
