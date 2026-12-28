-- Aggregate, runtime filter and function pushdown
CREATE TABLE t (id INT, s STRING, d DATE, st STRUCT<x: INT>, dec DECIMAL(9, 2), ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts));
INSERT INTO t VALUES (1, 'a', DATE '2024-01-01', named_struct('x', 1), 1.5, TIMESTAMP '2024-01-01 00:00:00'), (2, 'b', NULL, NULL, 2.5, TIMESTAMP '2024-01-02 00:00:00');
EXPLAIN SELECT count(*), count(id), max(d), min(dec), max(st.x) FROM t;
--> HashAggregate < Exchange < HashAggregate < Project < LocalTableScan
SELECT count(*), count(id), max(d), min(dec), max(st.x) FROM t;
--> 2 | 2 | 2024-01-01 | 1.50 | 1
EXPLAIN SELECT max(s) FROM t;
--> SortAggregate < Exchange < SortAggregate < BatchScan[]
EXPLAIN SELECT count(*) FROM t WHERE ts >= TIMESTAMP '2024-01-02 00:00:00';
--> HashAggregate < Exchange < HashAggregate < Project < LocalTableScan
EXPLAIN SELECT count(*) FROM t WHERE id > 1;
--> HashAggregate < Exchange < HashAggregate < Project < Filter < BatchScan[id IS NOT NULL, id > 1]
EXPLAIN SELECT max(id) FROM t WHERE s = 'a';
--> HashAggregate < Exchange < HashAggregate < Project < Filter < BatchScan[s IS NOT NULL, s = 'a']
SET `spark.sql.iceberg.aggregate-push-down.enabled` = false;
--> spark.sql.iceberg.aggregate-push-down.enabled | false
EXPLAIN SELECT count(*) FROM t;
--> HashAggregate < Exchange < HashAggregate < BatchScan[]
EXPLAIN SELECT id FROM t WHERE validation.system.days(ts) = DATE '2024-01-01';
--> Project < ColumnarToRow < BatchScan[day(ts) = 19723]
EXPLAIN SELECT id FROM t WHERE validation.system.bucket(4, id) = 1;
--> Filter < ColumnarToRow < BatchScan[bucket[4](id) = 1]
EXPLAIN SELECT id FROM t WHERE NOT (id = 1) AND s <=> 'a';
--> Project < Filter < BatchScan[id IS NOT NULL, NOT (id = 1), s = 'a']
EXPLAIN SELECT id FROM t WHERE s LIKE '%a' OR s LIKE 'a%';
--> Project < Filter < ColumnarToRow < BatchScan[]
EXPLAIN SELECT id FROM t WHERE id = 1L OR dec > 1;
--> Project < Filter < ColumnarToRow < BatchScan[(id = 1 OR dec > 1.00)]
CREATE TABLE fact (id INT, p INT) USING iceberg PARTITIONED BY (p);
CREATE TABLE dim (p INT, name STRING) USING iceberg;
INSERT INTO fact VALUES (1, 1), (2, 2), (3, 3);
INSERT INTO dim VALUES (1, 'one'), (2, 'two');
SET spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly = false;
--> spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly | false
EXPLAIN SELECT f.id FROM fact f JOIN dim d ON f.p = d.p WHERE d.name = 'one';
--> Project < BroadcastHashJoin < BatchScan[p IS NOT NULL] < SubqueryAdaptiveBroadcast < Project < Filter < BatchScan[name IS NOT NULL, name = 'one', p IS NOT NULL] < BroadcastExchange < Project < Filter < BatchScan[name IS NOT NULL, name = 'one', p IS NOT NULL]
SELECT f.id FROM fact f JOIN dim d ON f.p = d.p WHERE d.name = 'one';
--> 1
EXPLAIN SELECT id FROM fact ORDER BY id LIMIT 1;
--> TakeOrderedAndProject < ColumnarToRow < BatchScan[]
