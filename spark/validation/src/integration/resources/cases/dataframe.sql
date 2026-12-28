-- DataFrame reads and writes
CREATE TABLE t (id INT, data STRING) USING iceberg PARTITIONED BY (data);
JAVA append db.t AS SELECT 1 AS id, 'a' AS data;
JAVA append db.t OPTIONS (snapshot-property.k=v) AS SELECT 'b' AS data, 2 AS id;
SELECT summary['k'] FROM db.t.snapshots WHERE summary['k'] IS NOT NULL;
--> v
LET s1 = SELECT snapshot_id FROM db.t.refs WHERE name = 'main';
JAVA overwrite db.t ON data = 'a' AS SELECT 10 AS id, 'a' AS data;
JAVA overwrite db.t ON id = 10 AS SELECT 11 AS id, 'a' AS data;
JAVA overwritePartitions db.t AS SELECT 20 AS id, 'b' AS data;
JAVA table db.t;
--> 11 | a
--> 20 | b
JAVA save validation.db.t AS SELECT 30 AS id, 'c' AS data;
JAVA save validation.db.t OPTIONS (mode=overwrite, overwrite-mode=dynamic) AS SELECT 31 AS id, 'c' AS data;
JAVA load validation.db.t;
--> 11 | a
--> 20 | b
--> 31 | c
JAVA insertInto db.t AS SELECT 40, 'd';
JAVA saveAsTable db.t AS SELECT 41 AS id, 'd' AS data;
JAVA load validation.db.t OPTIONS (versionAsOf=${s1});
--> 1 | a
--> 2 | b
JAVA table db.t OPTIONS (versionAsOf=${s1});
--> 11 | a
--> 20 | b
--> 31 | c
--> 40 | d
--> 41 | d
--> since 4.0: Spark applies time travel options to DataFrameReader.table, before 4.0 they were ignored
--> 1 | a
--> 2 | b
JAVA load validation.db.t OPTIONS (snapshot-id=${s1});
--> 1 | a
--> 2 | b
--> since 4.1: The Iceberg 4.1 module dropped its own time travel options in favor of versionAsOf and timestampAsOf
--> error IllegalArgumentException: Time travel option `snapshot-id` is no longer supported, use Spark built-in `versionAsOf` instead
JAVA load validation.db.t OPTIONS (timestampAsOf=1990-01-01);
--> error IllegalArgumentException: Cannot find a snapshot older than 1990-01-01T00:00:00+00:00
JAVA load validation.db.t OPTIONS (vectorization-enabled=false, split-size=128);
--> 11 | a
--> 20 | b
--> 31 | c
--> 40 | d
--> 41 | d
JAVA load validation.db.missing;
--> error TABLE_OR_VIEW_NOT_FOUND
ALTER TABLE t CREATE BRANCH dev;
JAVA append db.t OPTIONS (branch=dev) AS SELECT 50 AS id, 'e' AS data;
JAVA load validation.db.t OPTIONS (branch=dev);
--> 11 | a
--> 20 | b
--> 31 | c
--> 40 | d
--> 41 | d
JAVA load validation.db.t OPTIONS (branch=dev, versionAsOf=${s1});
--> error IllegalArgumentException: Cannot do time-travel based on both table identifier and AS OF
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Can't time travel in branch
JAVA append db.t OPTIONS (versionAsOf=${s1}) AS SELECT 51 AS id, 'e' AS data;
JAVA append db.t AS SELECT 'x' AS id, 'e' AS data;
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST
JAVA append db.t AS SELECT 1 AS id;
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
JAVA append db.t AS SELECT 1 AS id, 'e' AS data, 2 AS extra;
--> error INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS
JAVA append db.t OPTIONS (merge-schema=true) AS SELECT 1 AS id, 'e' AS data, 2 AS extra;
--> error INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS
ALTER TABLE t SET TBLPROPERTIES ('write.spark.accept-any-schema' = 'true');
JAVA append db.t OPTIONS (merge-schema=true) AS SELECT 60 AS id, 'e' AS data, 2 AS extra;
SELECT * FROM t WHERE id >= 40;
--> 40 | d | null
--> 41 | d | null
--> 50 | e | null
--> 51 | e | null
--> 60 | e | 2
JAVA append db.t OPTIONS (write-format=orc) AS SELECT 61 AS id, 'f' AS data;
JAVA append db.t OPTIONS (write-format=avro) AS SELECT 62 AS id, 'f' AS data;
SELECT DISTINCT file_format FROM db.t.files;
--> AVRO
--> ORC
--> PARQUET
JAVA create db.created AS SELECT 'p' AS part, 1 AS id;
JAVA create db.created AS SELECT 'p' AS part, 1 AS id;
--> error TABLE_OR_VIEW_ALREADY_EXISTS
SELECT partition, record_count FROM db.created.files;
--> {p} | 1
SHOW TBLPROPERTIES created ('created-by');
--> created-by | java
JAVA replace db.created AS SELECT 2 AS id;
JAVA createOrReplace db.created AS SELECT 3 AS id;
JAVA replace db.missing AS SELECT 2 AS id;
--> error TABLE_OR_VIEW_NOT_FOUND
SELECT * FROM created;
--> 3
CREATE TABLE merged (id INT, data STRING) USING iceberg;
INSERT INTO merged VALUES (1, 'old'), (2, 'kept');
CREATE TEMPORARY VIEW updates AS SELECT * FROM VALUES (1, 'new'), (3, 'added') AS updates(id, data);
JAVA mergeInto db.merged ON merged.id = updates.id AS SELECT * FROM updates;
--> error NoSuchMethodException: org.apache.spark.sql.Dataset.mergeInto(java.lang.String,org.apache.spark.sql.Column)
--> since 4.0: Spark added Dataset.mergeInto
SELECT * FROM merged;
--> 1 | old
--> 2 | kept
--> since 4.0: Spark added Dataset.mergeInto
--> 1 | new
--> 2 | kept
--> 3 | added
