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

import java.util.Map;
import org.apache.spark.sql.execution.CommandResultExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanExecBase;
import org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec;
import org.apache.spark.sql.execution.metric.SQLMetric;
import scala.Tuple2;
import scala.collection.Iterator;

/** Reads the metrics that Iceberg scans and writes add to a finished Spark plan. */
class PlanMetrics {
  private PlanMetrics() {}

  static void collect(SparkPlan plan, Map<String, Long> metrics) {
    if (plan instanceof CommandResultExec) {
      collect(((CommandResultExec) plan).commandPhysicalPlan(), metrics);
    } else if (plan instanceof AdaptiveSparkPlanExec) {
      collect(((AdaptiveSparkPlanExec) plan).executedPlan(), metrics);
    } else if (plan instanceof QueryStageExec) {
      collect(((QueryStageExec) plan).plan(), metrics);
    }

    if (plan instanceof DataSourceV2ScanExecBase) {
      add("scan", plan, metrics);
    } else if (plan instanceof V2ExistingTableWriteExec) {
      add("write", plan, metrics);
    }

    Iterator<SparkPlan> children = plan.children().iterator();
    while (children.hasNext()) {
      collect(children.next(), metrics);
    }
  }

  private static void add(String node, SparkPlan plan, Map<String, Long> metrics) {
    Iterator<Tuple2<String, SQLMetric>> iterator = plan.metrics().iterator();
    while (iterator.hasNext()) {
      Tuple2<String, SQLMetric> metric = iterator.next();
      metrics.merge(node + "." + metric._1(), metric._2().value(), Long::sum);
    }
  }
}
