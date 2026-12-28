-- How writes are clustered and sorted for each distribution mode
CREATE TABLE src (id INT, p INT) USING iceberg;
INSERT INTO src SELECT CAST(id AS INT), CAST(id % 2 AS INT) FROM range(10);
CREATE TABLE t (id INT, p INT) USING iceberg PARTITIONED BY (p);
SET spark.sql.adaptive.enabled = false;
--> spark.sql.adaptive.enabled | false
EXPLAIN INSERT INTO t SELECT * FROM src;
--> AppendData < Exchange < ColumnarToRow < BatchScan[]
INSERT INTO t SELECT * FROM src;
SELECT partition, record_count FROM db.t.files;
--> {0} | 5
--> {1} | 5
ALTER TABLE t SET TBLPROPERTIES ('write.distribution-mode' = 'range');
EXPLAIN INSERT INTO t SELECT * FROM src;
--> AppendData < Exchange < ColumnarToRow < BatchScan[]
ALTER TABLE t SET TBLPROPERTIES ('write.distribution-mode' = 'none');
EXPLAIN INSERT INTO t SELECT * FROM src;
--> AppendData < ColumnarToRow < BatchScan[]
ALTER TABLE t WRITE ORDERED BY id;
EXPLAIN INSERT INTO t SELECT * FROM src;
--> AppendData < Sort < Exchange < ColumnarToRow < BatchScan[]
ALTER TABLE t WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id;
EXPLAIN INSERT OVERWRITE t SELECT * FROM src;
--> OverwriteByExpression < Sort < Exchange < ColumnarToRow < BatchScan[]
EXPLAIN DELETE FROM t WHERE id = 1;
--> ReplaceData < Sort < Exchange < Project < Filter < ColumnarToRow < BatchScan[id = 1] < Subquery < HashAggregate < Exchange < HashAggregate < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 1]
EXPLAIN UPDATE t SET id = 1 WHERE id = 2;
--> ReplaceData < Sort < Exchange < Project < ColumnarToRow < BatchScan[id = 2] < Subquery < HashAggregate < Exchange < HashAggregate < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 2]
ALTER TABLE t SET TBLPROPERTIES ('write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read', 'format-version' = '2');
EXPLAIN DELETE FROM t WHERE id = 1;
--> WriteDelta < Exchange < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 1]
EXPLAIN UPDATE t SET id = 1 WHERE id = 2;
--> WriteDelta < Sort < Exchange < Expand < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 2]
--> since 4.2: Spark filters files at runtime for merge-on-read operations too, not only for copy-on-write
--> WriteDelta < Sort < Exchange < Expand < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 2] < Subquery < HashAggregate < Exchange < HashAggregate < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL, id = 2]
EXPLAIN MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *;
--> WriteDelta < Sort < Exchange < MergeRowsExec < Project < BroadcastHashJoin < BroadcastExchange < Project < Filter < ColumnarToRow < BatchScan[id IS NOT NULL] < ColumnarToRow < BatchScan[]
