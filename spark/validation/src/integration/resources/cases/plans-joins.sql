-- Storage-partitioned joins: a plan without Exchange means no shuffle
SET spark.sql.autoBroadcastJoinThreshold = -1;
--> spark.sql.autoBroadcastJoinThreshold | -1
SET spark.sql.adaptive.enabled = false;
--> spark.sql.adaptive.enabled | false
SET spark.sql.sources.v2.bucketing.enabled = true;
--> spark.sql.sources.v2.bucketing.enabled | true
SET spark.sql.sources.v2.bucketing.pushPartValues.enabled = true;
--> spark.sql.sources.v2.bucketing.pushPartValues.enabled | true
SET spark.sql.requireAllClusterKeysForCoPartition = false;
--> spark.sql.requireAllClusterKeysForCoPartition | false
SET `spark.sql.iceberg.planning.preserve-data-grouping` = true;
--> spark.sql.iceberg.planning.preserve-data-grouping | true
CREATE TABLE a (id INT, ts TIMESTAMP, p STRING) USING iceberg PARTITIONED BY (bucket(4, id));
CREATE TABLE b (id INT, ts TIMESTAMP, p STRING) USING iceberg PARTITIONED BY (bucket(4, id));
CREATE TABLE c (id INT, ts TIMESTAMP, p STRING) USING iceberg PARTITIONED BY (bucket(2, id));
CREATE TABLE d (id INT, ts TIMESTAMP, p STRING) USING iceberg PARTITIONED BY (days(ts), p);
CREATE TABLE h (id INT, ts TIMESTAMP, p STRING) USING iceberg PARTITIONED BY (hours(ts), p);
INSERT INTO a SELECT CAST(id AS INT), TIMESTAMP '2024-01-01 00:00:00' + make_dt_interval(CAST(id AS INT)), CAST(id % 2 AS STRING) FROM range(8);
INSERT INTO b SELECT * FROM a WHERE id < 5;
INSERT INTO c SELECT * FROM a;
INSERT INTO d SELECT * FROM a;
INSERT INTO h SELECT * FROM a;
EXPLAIN SELECT a.id FROM a JOIN b ON a.id = b.id;
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL]
SELECT a.id FROM a JOIN b ON a.id = b.id;
--> 0
--> 1
--> 2
--> 3
--> 4
EXPLAIN SELECT a.id FROM a LEFT JOIN b ON a.id = b.id;
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[] < Sort < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[] < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL]
EXPLAIN SELECT x.id FROM d x JOIN d y ON x.ts = y.ts AND x.p = y.p;
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL] < Sort < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL]
EXPLAIN SELECT id, count(*) FROM a GROUP BY id;
--> HashAggregate < HashAggregate < ColumnarToRow < BatchScan[]
SELECT id, count(*) FROM a GROUP BY id;
--> 0 | 1
--> 1 | 1
--> 2 | 1
--> 3 | 1
--> 4 | 1
--> 5 | 1
--> 6 | 1
--> 7 | 1
SET spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled = true;
--> spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled | true
SET spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled = true;
--> spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled | true
EXPLAIN SELECT x.id FROM d x JOIN d y ON x.p = y.p;
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[p IS NOT NULL] < Sort < ColumnarToRow < BatchScan[p IS NOT NULL]
SELECT count(*) FROM d x JOIN d y ON x.p = y.p;
--> 32
EXPLAIN SELECT a.id FROM a JOIN c ON a.id = c.id;
--> Project < SortMergeJoin < Sort < Exchange < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < Exchange < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.0: Spark turned on storage-partitioned joins by default (spark.sql.sources.v2.bucketing.pushPartValues.enabled)
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL]
SELECT a.id FROM a JOIN c ON a.id = c.id;
--> 0
--> 1
--> 2
--> 3
--> 4
--> 5
--> 6
--> 7
EXPLAIN SELECT d.id FROM d JOIN h ON d.ts = h.ts AND d.p = h.p;
--> Project < SortMergeJoin < Sort < Exchange < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL] < Sort < Exchange < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL]
--> since 4.0: Spark turned on storage-partitioned joins by default (spark.sql.sources.v2.bucketing.pushPartValues.enabled)
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL] < Sort < ColumnarToRow < BatchScan[ts IS NOT NULL, p IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[ts IS NOT NULL, p IS NOT NULL] < Sort < ColumnarToRow < GroupPartitions < BatchScan[ts IS NOT NULL, p IS NOT NULL]
SELECT d.id FROM d JOIN h ON d.ts = h.ts AND d.p = h.p;
--> 0
--> 1
--> 2
--> 3
--> 4
--> 5
--> 6
--> 7
EXPLAIN MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN UPDATE SET p = b.p;
--> ReplaceData < Exchange < Project < MergeRowsExec < Project < SortMergeJoin < Sort < Project < ColumnarToRow < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < Project < Filter < ColumnarToRow < BatchScan[] < Sort < Project < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.0: Spark plans MERGE without a second Project, and storage-partitioned joins are on by default
--> ReplaceData < Exchange < MergeRowsExec < Project < SortMergeJoin < Sort < Project < ColumnarToRow < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < Project < Filter < ColumnarToRow < BatchScan[] < Sort < Project < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node and drops redundant Project and Filter nodes
--> ReplaceData < Exchange < MergeRowsExec < Project < SortMergeJoin < Sort < GroupPartitions < Project < ColumnarToRow < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < GroupPartitions < Project < ColumnarToRow < BatchScan[id IS NOT NULL]
SET spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled = true;
--> spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled | true
EXPLAIN SELECT a.id FROM a JOIN b ON a.id = b.id;
--> Project < SortMergeJoin < Sort < ColumnarToRow < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < ColumnarToRow < GroupPartitions < BatchScan[id IS NOT NULL]
SELECT a.id FROM a JOIN b ON a.id = b.id;
--> 0
--> 1
--> 2
--> 3
--> 4
