-- Scan planning on executors, and everything that Spark sends to them, with Kryo serialization
-- application conf spark.serializer=org.apache.spark.serializer.KryoSerializer
CREATE TABLE t (id INT, data STRING, st STRUCT<a: INT, b: ARRAY<STRING>>) USING iceberg PARTITIONED BY (data, bucket(4, id)) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'copy-on-write');
INSERT INTO t SELECT id, concat('p', id % 3), named_struct('a', id, 'b', array('x')) FROM range(30);
INSERT INTO t SELECT id, concat('p', id % 3), NULL FROM range(30, 60);
DELETE FROM t WHERE id % 10 = 1;
UPDATE t SET data = 'moved' WHERE id = 5;
SET `spark.sql.iceberg.data-planning-mode` = distributed;
--> spark.sql.iceberg.data-planning-mode | distributed
SET `spark.sql.iceberg.delete-planning-mode` = distributed;
--> spark.sql.iceberg.delete-planning-mode | distributed
SELECT count(*), sum(id) FROM t;
--> 54 | 1614
SELECT id, st FROM t WHERE data = 'p1' AND id < 10;
--> 4 | {4, [x]}
--> 7 | {7, [x]}
SELECT id FROM t WHERE data IN ('moved', 'missing');
--> 5
JAVA metrics t AS SELECT * FROM t WHERE data = 'p2';
--> 2 other metrics are 0
--> scan.indexedDeleteFiles=2
--> scan.numDeletes=3
--> scan.numOutputRows=17
--> scan.numSplits=8
--> scan.positionalDeleteFiles=2
--> scan.resultDataFiles=8
--> scan.resultDeleteFiles=2
--> scan.scannedDataManifests=2
--> scan.scannedDeleteManifests=2
--> scan.skippedDataFiles=15
--> scan.skippedDataManifests=1
--> scan.skippedDeleteFiles=4
--> scan.totalDataManifest=3
--> scan.totalDeleteManifests=2
--> since 4.1: The Iceberg 4.1 module reports the scan duration
--> 2 other metrics are 0
--> scan.indexedDeleteFiles=2
--> scan.numDeletes=3
--> scan.numOutputRows=17
--> scan.numSplits=8
--> scan.positionalDeleteFiles=2
--> scan.resultDataFiles=8
--> scan.resultDeleteFiles=2
--> scan.scanDuration is set
--> scan.scannedDataManifests=2
--> scan.scannedDeleteManifests=2
--> scan.skippedDataFiles=15
--> scan.skippedDataManifests=1
--> scan.skippedDeleteFiles=4
--> scan.totalDataManifest=3
--> scan.totalDeleteManifests=2
MERGE INTO t USING (SELECT explode(array(6, 100)) AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, data) VALUES (s.id, 'new');
UPDATE t SET data = 'moved' WHERE id = 7;
SELECT count(*), sum(id) FROM t;
--> 54 | 1708
SET `spark.sql.iceberg.data-planning-mode` = local;
--> spark.sql.iceberg.data-planning-mode | local
SELECT count(*), sum(id) FROM t;
--> 54 | 1708
SET `spark.sql.iceberg.data-planning-mode` = auto;
--> spark.sql.iceberg.data-planning-mode | auto
SET `spark.sql.iceberg.delete-planning-mode` = local;
--> spark.sql.iceberg.delete-planning-mode | local
SELECT count(*), sum(id) FROM t;
--> 54 | 1708
SET `spark.sql.iceberg.data-planning-mode` = distributed;
--> spark.sql.iceberg.data-planning-mode | distributed
SELECT content, count(*) > 0, sum(record_count) FROM db.t.files GROUP BY content;
--> 0 | true | 61
--> 1 | true | 8
SELECT partition.data, sum(record_count) FROM db.t.partitions GROUP BY partition.data;
--> moved | 2
--> new | 1
--> p0 | 18
--> p1 | 20
--> p2 | 20
CALL system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'));
--> 25 | 14 | <bytes> | 0 | 0
CALL system.rewrite_manifests('db.t');
--> 9 | 2
SELECT count(*), sum(id) FROM t;
--> 54 | 1708
CREATE NAMESPACE files.db;
CREATE TABLE files.db.t USING iceberg PARTITIONED BY (data) AS SELECT * FROM t;
CREATE TABLE spark_catalog.default.ser_kryo USING parquet PARTITIONED BY (p) AS SELECT id, id % 2 AS p FROM range(10);
CREATE TABLE files.db.imported (id BIGINT, p BIGINT) USING iceberg PARTITIONED BY (p);
CALL files.system.add_files(table => 'db.imported', source_table => 'spark_catalog.default.ser_kryo');
--> 4 | null
SELECT count(*), sum(id) FROM files.db.imported;
--> 10 | 45
DROP TABLE spark_catalog.default.ser_kryo;
SELECT t.id FROM t JOIN files.db.t f ON t.id = f.id AND t.data = f.data WHERE f.id < 12;
--> 0
--> 10
--> 2
--> 3
--> 4
--> 5
--> 7
--> 8
--> 9
CREATE TABLE stream_target (id INT, data STRING, st STRUCT<a: INT, b: ARRAY<STRING>>) USING iceberg;
JAVA stream files.db.t OPTIONS (to=db.stream_target, checkpoint=${tmp}/cp);
SELECT count(*), sum(id) FROM stream_target;
--> 54 | 1708
