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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestSessionCatalogHiveViews extends ExtensionsTestBase {

  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.SPARK_SESSION.catalogName(),
        SparkCatalogConfig.SPARK_SESSION.implementation(),
        SparkCatalogConfig.SPARK_SESSION.properties()
      }
    };
  }

  @BeforeEach
  public void createTable() {
    sql("CREATE TABLE %s (a INT, b INT) USING iceberg", tableName);
    sql("INSERT INTO %s VALUES (1, 2)", tableName);
  }

  @AfterEach
  public void dropViewsAndTable() {
    sql("DROP VIEW IF EXISTS %s", viewName("outer_view"));
    sql("DROP VIEW IF EXISTS %s", viewName("aliased"));
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void readViewOverValuesWithSchemaEvolution() {
    sql("CREATE VIEW %s (c1, c2) WITH SCHEMA EVOLUTION AS VALUES (1, 2)", viewName("aliased"));

    assertThat(sql("SELECT * FROM %s", viewName("aliased"))).containsExactly(row(1, 2));
  }

  @Test
  public void readViewWithSwappedColumnNames() {
    sql("CREATE VIEW %s (a, b) AS SELECT b, a FROM %s", viewName("aliased"), tableName);

    assertThat(sql("SELECT a, b FROM %s", viewName("aliased"))).containsExactly(row(2, 1));
  }

  @Test
  public void readNestedViewWithReferencedBy() {
    sql("CREATE VIEW %s (c1, c2) AS SELECT a, b FROM %s", viewName("aliased"), tableName);
    sql("CREATE VIEW %s (d) AS SELECT c2 FROM %s", viewName("outer_view"), viewName("aliased"));

    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.REFERENCED_BY_ENABLED, "true"),
        () -> assertThat(sql("SELECT * FROM %s", viewName("outer_view"))).containsExactly(row(2)));
  }

  @Test
  public void readHiveView() {
    // without the Iceberg session catalog, Spark creates a Hive view
    String catalogConf = "spark.sql.catalog." + catalogName;
    spark.conf().unset(catalogConf);
    spark.sessionState().catalogManager().reset();
    try {
      sql("CREATE VIEW %s (a, b) AS VALUES (2, 1)", viewName("aliased"));
    } finally {
      spark.conf().set(catalogConf, implementation);
      spark.sessionState().catalogManager().reset();
    }

    assertThat(sql("SELECT a, b FROM %s", viewName("aliased"))).containsExactly(row(2, 1));
  }

  private String viewName(String name) {
    return catalogName + ".default." + name;
  }
}
