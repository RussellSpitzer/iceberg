-- Failed writes must not commit, and must delete the files that they wrote
CREATE NAMESPACE files.db;
CREATE TABLE files.db.src (id INT, data STRING) USING iceberg;
INSERT INTO files.db.src SELECT /*+ COALESCE(1) */ id, CAST(id % 2 AS STRING) FROM range(10);
CREATE TABLE files.db.t (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO files.db.t VALUES (1, 'a');
JAVA listFiles ${tmp}/files/db/t/data;
--> .parquet x1
-- rows that are not clustered by partition fail once a file is closed
JAVA append files.db.t OPTIONS (use-table-distribution-and-ordering=false, fanout-enabled=false) AS SELECT * FROM files.db.src;
--> error IllegalStateException: Incoming records violate the writer assumption that records are clustered by spec and by partition within each spec. Either cluster the incoming records or switch to fanout writers.
JAVA listFiles ${tmp}/files/db/t/data;
--> .parquet x1
INSERT INTO files.db.t SELECT id, CAST(CASE WHEN id = 9 THEN raise_error('stop') ELSE data END AS STRING) FROM files.db.src;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
INSERT OVERWRITE files.db.t SELECT id, CAST(CASE WHEN id = 9 THEN raise_error('stop') ELSE data END AS STRING) FROM files.db.src;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
JAVA listFiles ${tmp}/files/db/t/data;
--> .parquet x1
UPDATE files.db.t SET data = CAST(raise_error('stop') AS STRING) WHERE id = 1;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
MERGE INTO files.db.t USING files.db.src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = CAST(raise_error('stop') AS STRING) WHEN NOT MATCHED THEN INSERT *;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
ALTER TABLE files.db.t SET TBLPROPERTIES ('write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
UPDATE files.db.t SET data = CAST(raise_error('stop') AS STRING) WHERE id = 1;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
MERGE INTO files.db.t USING files.db.src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = CAST(raise_error('stop') AS STRING) WHEN NOT MATCHED THEN INSERT *;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
JAVA listFiles ${tmp}/files/db/t/data;
--> .parquet x1
SELECT * FROM files.db.t;
--> 1 | a
SELECT count(*) FROM files.db.t.snapshots;
--> 1
-- a commit that fails validation deletes its files too
CONCURRENTLY UPDATE files.db.t SET data = 'other' WHERE id = 1;
UPDATE files.db.t SET data = 'z' WHERE run_concurrent(id) = 1;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/t/data/data=other/<file>.parquet]
JAVA listFiles ${tmp}/files/db/t/data;
--> .parquet x3
SELECT * FROM files.db.t;
--> 1 | other
CREATE TABLE files.db.failed USING iceberg AS SELECT id, CAST(raise_error('stop') AS STRING) AS data FROM files.db.src;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
SHOW TABLES IN files.db;
--> db | src | false
--> db | t | false
