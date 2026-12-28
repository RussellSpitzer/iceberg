-- Readers must close every stream, also when a query stops early
SET `spark.sql.catalog.tracked` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.tracked | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.tracked.catalog-impl` = org.apache.iceberg.spark.validation.MockRestCatalog;
--> spark.sql.catalog.tracked.catalog-impl | org.apache.iceberg.spark.validation.MockRestCatalog
SET `spark.sql.catalog.tracked.uri` = ${tmp};
--> spark.sql.catalog.tracked.uri | ${tmp}
SET `spark.sql.catalog.tracked.io-impl` = org.apache.iceberg.spark.validation.TrackingFileIO;
--> spark.sql.catalog.tracked.io-impl | org.apache.iceberg.spark.validation.TrackingFileIO
CREATE NAMESPACE tracked.db;
CREATE TABLE tracked.db.t (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.target-file-size-bytes' = '5000', 'write.parquet.row-group-size-bytes' = '2000', 'write.parquet.row-group-check-min-record-count' = '100', 'write.parquet.row-group-check-max-record-count' = '100');
INSERT INTO tracked.db.t SELECT id, repeat('x', id % 10) FROM range(5000);
DELETE FROM tracked.db.t WHERE id % 100 = 0;
JAVA openStreams t;
--> 0 streams left open
SELECT count(*), sum(length(data)) FROM tracked.db.t;
--> 4950 | 22500
JAVA openStreams t;
--> 0 streams left open
SELECT count(*) FROM (SELECT * FROM tracked.db.t LIMIT 1);
--> 1
JAVA openStreams t;
--> 0 streams left open
SELECT raise_error('stop') FROM tracked.db.t WHERE id = 10;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
JAVA openStreams t;
--> 0 streams left open
SET `spark.sql.iceberg.vectorization.enabled` = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT count(*), sum(length(data)) FROM tracked.db.t;
--> 4950 | 22500
SELECT count(*) FROM (SELECT * FROM tracked.db.t LIMIT 1);
--> 1
JAVA openStreams t;
--> 0 streams left open
SELECT count(*) FROM (SELECT * FROM tracked.db.t.position_deletes LIMIT 1);
--> 1
SELECT count(*) > 1 FROM tracked.db.t.files;
--> true
JAVA openStreams t;
--> 0 streams left open
UPDATE tracked.db.t SET data = 'y' WHERE id = 7;
CALL tracked.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true', 'target-file-size-bytes', '10000000'));
--> 4 | 1 | <bytes> | 0 | 0
SELECT count(*) FROM tracked.db.t;
--> 4950
JAVA openStreams t;
--> 0 streams left open
ALTER TABLE tracked.db.t SET TBLPROPERTIES ('write.format.default' = 'orc');
INSERT INTO tracked.db.t SELECT id, 'orc' FROM range(1000);
ALTER TABLE tracked.db.t SET TBLPROPERTIES ('write.format.default' = 'avro');
INSERT INTO tracked.db.t SELECT id, 'avro' FROM range(1000);
SELECT count(*) FROM tracked.db.t WHERE length(data) > 2;
--> 5499
SELECT count(*) FROM (SELECT * FROM tracked.db.t WHERE data = 'orc' LIMIT 1);
--> 1
SELECT count(*) FROM (SELECT * FROM tracked.db.t WHERE data = 'avro' LIMIT 1);
--> 1
JAVA openStreams t;
--> 0 streams left open
