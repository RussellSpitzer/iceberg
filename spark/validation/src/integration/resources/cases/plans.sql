-- Filters, aggregates and joins that Iceberg can answer without a full scan or a shuffle
CREATE TABLE t (id INT, p STRING, s STRUCT<x: INT>, ts TIMESTAMP) USING iceberg PARTITIONED BY (p);
INSERT INTO t VALUES (1, 'a', named_struct('x', 1), TIMESTAMP '2024-01-01 00:00:00'), (2, 'b', NULL, NULL);
EXPLAIN SELECT id FROM t WHERE p = 'a';
--> Project < ColumnarToRow < BatchScan[p IS NOT NULL, p = 'a']
EXPLAIN SELECT id FROM t WHERE id > 1 AND p LIKE 'a%';
--> Project < Filter < BatchScan[id IS NOT NULL, p IS NOT NULL, id > 1, p LIKE 'a%']
EXPLAIN SELECT id FROM t WHERE s.x = 1;
--> Project < Filter < BatchScan[s.x IS NOT NULL, s.x = 1]
--> since 4.0: The Iceberg 4.0 module reads structs with the vectorized reader
--> Project < Filter < ColumnarToRow < BatchScan[s.x IS NOT NULL, s.x = 1]
EXPLAIN SELECT id FROM t WHERE id IN (1, 2) OR id IS NULL;
--> Filter < ColumnarToRow < BatchScan[(id IN (1, 2) OR id IS NULL)]
EXPLAIN SELECT id FROM t WHERE upper(p) = 'A';
--> Project < Filter < ColumnarToRow < BatchScan[p IS NOT NULL]
EXPLAIN SELECT id FROM t WHERE validation.system.truncate(1, p) = 'a';
--> Project < ColumnarToRow < BatchScan[truncate[1](p) = 'a']
EXPLAIN SELECT id FROM t WHERE CAST(ts AS DATE) = DATE '2024-01-01';
--> Project < Filter < ColumnarToRow < BatchScan[ts IS NOT NULL, ts >= <id>, ts < <id>]
EXPLAIN SELECT id FROM t WHERE rand() < 2 AND p = 'a';
--> Project < ColumnarToRow < BatchScan[p IS NOT NULL, p = 'a']
EXPLAIN SELECT count(*), min(id), max(id) FROM t;
--> HashAggregate < Exchange < HashAggregate < Project < LocalTableScan
EXPLAIN SELECT p, count(*) FROM t GROUP BY p;
--> HashAggregate < Exchange < HashAggregate < BatchScan[]
EXPLAIN SELECT id FROM t LIMIT 1;
--> CollectLimit < ColumnarToRow < BatchScan[]
EXPLAIN DELETE FROM t WHERE p = 'a';
--> DeleteFromTable
EXPLAIN DELETE FROM t WHERE id = 1;
--> DeleteFromTable

CREATE TABLE l (id INT, v STRING) USING iceberg PARTITIONED BY (bucket(4, id));
CREATE TABLE r (id INT, v STRING) USING iceberg PARTITIONED BY (bucket(4, id));
INSERT INTO l VALUES (1, 'l1'), (2, 'l2'), (3, 'l3');
INSERT INTO r VALUES (1, 'r1'), (2, 'r2'), (4, 'r4');
SET spark.sql.autoBroadcastJoinThreshold = -1;
--> spark.sql.autoBroadcastJoinThreshold | -1
EXPLAIN SELECT l.id, r.v FROM l JOIN r ON l.id = r.id;
--> Project < SortMergeJoin < Sort < Exchange < BatchScan[id IS NOT NULL] < Sort < Exchange < BatchScan[id IS NOT NULL]
SET spark.sql.sources.v2.bucketing.enabled = true;
--> spark.sql.sources.v2.bucketing.enabled | true
SET `spark.sql.iceberg.planning.preserve-data-grouping` = true;
--> spark.sql.iceberg.planning.preserve-data-grouping | true
SET spark.sql.requireAllClusterKeysForCoPartition = false;
--> spark.sql.requireAllClusterKeysForCoPartition | false
EXPLAIN SELECT l.id, r.v FROM l JOIN r ON l.id = r.id;
--> Project < SortMergeJoin < Sort < Exchange < BatchScan[id IS NOT NULL] < Sort < Exchange < BatchScan[id IS NOT NULL]
--> since 4.0: Spark turned on storage-partitioned joins by default (spark.sql.sources.v2.bucketing.pushPartValues.enabled)
--> Project < SortMergeJoin < Sort < BatchScan[id IS NOT NULL] < Sort < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node
--> Project < SortMergeJoin < Sort < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < GroupPartitions < BatchScan[id IS NOT NULL]
SELECT l.id, r.v FROM l JOIN r ON l.id = r.id;
--> 1 | r1
--> 2 | r2
EXPLAIN SELECT id, count(*) FROM l GROUP BY id;
--> HashAggregate < HashAggregate < BatchScan[]
SELECT id, count(*) FROM l GROUP BY id;
--> 1 | 1
--> 2 | 1
--> 3 | 1
EXPLAIN MERGE INTO l USING r ON l.id = r.id WHEN MATCHED THEN UPDATE SET v = r.v;
--> ReplaceData < Exchange < Project < MergeRowsExec < Project < SortMergeJoin < Sort < Exchange < Project < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < Exchange < BatchScan[id IS NOT NULL] < Sort < Exchange < Project < Filter < BatchScan[] < Sort < Exchange < Project < BatchScan[id IS NOT NULL]
--> since 4.0: Spark plans MERGE without a second Project, and storage-partitioned joins are on by default
--> ReplaceData < Exchange < MergeRowsExec < Project < SortMergeJoin < Sort < Project < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < BatchScan[id IS NOT NULL] < Sort < Project < Filter < BatchScan[] < Sort < Project < BatchScan[id IS NOT NULL]
--> since 4.2: Spark groups the splits of a partition in a separate GroupPartitions node and drops redundant Project and Filter nodes
--> ReplaceData < Exchange < MergeRowsExec < Project < SortMergeJoin < Sort < GroupPartitions < Project < BatchScan[] < Subquery < HashAggregate < Exchange < HashAggregate < Project < SortMergeJoin < Sort < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < GroupPartitions < BatchScan[id IS NOT NULL] < Sort < GroupPartitions < Project < BatchScan[id IS NOT NULL]
