-- Conflict checks and null checks on DataFrame writes
CREATE TABLE t (id INT NOT NULL, data STRING) USING iceberg;
INSERT INTO t VALUES (1, 'a');
LET s1 = SELECT snapshot_id FROM db.t.refs WHERE name = 'main';
INSERT INTO t VALUES (1, 'conflict');
JAVA overwrite db.t OPTIONS (isolation-level=serializable, validate-from-snapshot-id=${s1}) ON id = 1 AS SELECT 1 AS id, 'b' AS data;
--> error ValidationException: Found conflicting files that can contain records matching ref(name="id") == 1: [/db/t/data/<file>.parquet]
JAVA overwrite db.t OPTIONS (isolation-level=snapshot, validate-from-snapshot-id=${s1}) ON id = 1 AS SELECT 1 AS id, 'b' AS data;
JAVA overwrite db.t OPTIONS (isolation-level=nope) ON id = 1 AS SELECT 1 AS id, 'b' AS data;
--> error IllegalArgumentException: No enum constant org.apache.iceberg.IsolationLevel.NOPE
SELECT * FROM t;
--> 1 | b
JAVA append db.t AS SELECT CAST(NULL AS INT) AS id, 'n' AS data;
--> error NullPointerException: Null value appeared in non-nullable field:
--> since 4.0: Spark reports null violations with their own error condition
--> error NOT_NULL_ASSERT_VIOLATION
JAVA append db.t OPTIONS (check-nullability=false) AS SELECT nullif(id, 5) AS id, 'opt' AS data FROM VALUES (4) AS v(id);
SELECT * FROM t;
--> 1 | b
--> 4 | opt
CREATE TABLE sorted (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('write.distribution-mode' = 'none');
JAVA append db.sorted OPTIONS (fanout-enabled=true) AS SELECT CAST(id AS INT) AS id, CAST(id % 2 AS INT) AS p FROM range(0, 6, 1, 1);
SELECT partition, record_count FROM db.sorted.files;
--> {0} | 3
--> {1} | 3
JAVA append db.sorted OPTIONS (distribution-mode=hash) AS SELECT CAST(id AS INT) AS id, CAST(id % 2 AS INT) AS p FROM range(0, 6, 1, 3);
SELECT partition, record_count FROM db.sorted.files;
--> {0} | 3
--> {0} | 3
--> {1} | 3
--> {1} | 3
JAVA append db.sorted OPTIONS (output-spec-id=9) AS SELECT 1 AS id, 1 AS p;
--> error IllegalArgumentException: Output spec id 9 is not a valid spec id for table
JAVA append db.sorted OPTIONS (compression-codec=nope) AS SELECT 1 AS id, 1 AS p;
--> error IllegalArgumentException: Unsupported compression codec: nope
JAVA append db.sorted OPTIONS (compression-codec=gzip, target-file-size-bytes=1) AS SELECT 1 AS id, 1 AS p;
SELECT count(*) FROM sorted;
--> 13
