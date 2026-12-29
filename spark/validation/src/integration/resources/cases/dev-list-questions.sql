-- Behavior that users asked about on the dev list

-- filters
-- a value of a map
CREATE TABLE people (name STRING, friends MAP<STRING, INT>, born DATE) USING iceberg PARTITIONED BY (born);
INSERT INTO people VALUES ('a', map('Josh', 10), DATE '2019-01-01'), ('b', map('Josh', 20), DATE '2019-01-02'), ('c', NULL, NULL);
SELECT name FROM people WHERE friends['Josh'] = 10;
--> a
SELECT name FROM people WHERE friends['Ann'] IS NULL;
--> a
--> b
--> c
-- dates that are compared to strings
SELECT name FROM people WHERE born = '2019-01-01';
--> a
SELECT name FROM people WHERE born > '2019-01-01';
--> b
EXPLAIN SELECT name FROM people WHERE born = '2019-01-01';
--> Project < ColumnarToRow < BatchScan[born IS NOT NULL, born = 17897]
-- files with only NULL do not match an inequality
CREATE TABLE only_null (id INT, v INT) USING iceberg;
INSERT INTO only_null VALUES (1, NULL);
INSERT INTO only_null VALUES (2, 5);
SELECT id FROM only_null WHERE v < 10;
--> 2
SELECT id FROM only_null WHERE v != 5;
SELECT id FROM only_null WHERE NOT (v = 6 AND id IN (1, 2));
--> 2
-- buckets of characters outside the basic plane
SELECT system.bucket(100, '💰'), system.bucket(100, 'a💰b');
--> 92 | 97

-- files that other engines wrote
-- lists and decimals in the legacy layout
SET spark.sql.parquet.writeLegacyFormat = true;
--> spark.sql.parquet.writeLegacyFormat | true
INSERT OVERWRITE DIRECTORY '${tmp}/legacy' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id, array('a', 'b') AS l, map('k', 1) AS m, CAST(1.5 AS DECIMAL(9, 2)) AS d;
INSERT OVERWRITE DIRECTORY '${tmp}/legacy_empty' USING parquet SELECT /*+ COALESCE(1) */ * FROM VALUES (2, array('c')), (3, array()), (4, NULL) AS v(id, l);
RESET spark.sql.parquet.writeLegacyFormat;
CREATE TABLE files.db.legacy (id INT, l ARRAY<STRING>, m MAP<STRING, INT>, d DECIMAL(9, 2)) USING iceberg;
CALL files.system.add_files(table => 'db.legacy', source_table => 'parquet.`${tmp}/legacy`');
--> 1 | null
SELECT * FROM files.db.legacy;
--> 1 | [a, b] | {k=1} | 1.50
SELECT id FROM files.db.legacy WHERE d = 1.5;
--> 1
-- known issue: an empty list in the legacy layout cannot be read (#9497)
CREATE TABLE files.db.legacy_empty (id INT, l ARRAY<STRING>) USING iceberg;
CALL files.system.add_files(table => 'db.legacy_empty', source_table => 'parquet.`${tmp}/legacy_empty`');
--> 1 | null
SELECT id FROM files.db.legacy_empty;
--> 2
--> 3
--> 4
SELECT * FROM parquet.`${tmp}/legacy_empty`;
--> 2 | [c]
--> 3 | []
--> 4 | null
SELECT * FROM files.db.legacy_empty;
--> error BufferUnderflowException: null
-- known issue: filters and row-based reads fail for strings without the string annotation
INSERT OVERWRITE DIRECTORY '${tmp}/binary' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id, CAST('abc' AS BINARY) AS s;
CREATE TABLE files.db.unannotated (id INT, s STRING) USING iceberg;
CALL files.system.add_files(table => 'db.unannotated', source_table => 'parquet.`${tmp}/binary`');
--> 1 | null
SELECT * FROM files.db.unannotated;
--> 1 | abc
SELECT id FROM files.db.unannotated WHERE s = 'abc';
--> error ClassCastException: class java.nio.HeapByteBuffer cannot be cast to class java.lang.CharSequence (java.nio.HeapByteBuffer and java.lang.CharSequence are in module java.base of loader 'bootstrap')
SET spark.sql.iceberg.vectorization.enabled = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT * FROM files.db.unannotated;
--> error ClassCastException: class [B cannot be cast to class org.apache.spark.unsafe.types.UTF8String ([B is in module java.base of loader 'bootstrap'; org.apache.spark.unsafe.types.UTF8String is in unnamed module of loader 'app')
RESET spark.sql.iceberg.vectorization.enabled;
-- known issue: DELETE cannot remove a partition whose files have no rows (#7949)
INSERT OVERWRITE DIRECTORY '${tmp}/no_rows/p=1' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id WHERE rand() > 2;
CREATE TABLE files.db.no_rows (id INT, p INT) USING iceberg PARTITIONED BY (p);
CALL files.system.add_files(table => 'db.no_rows', source_table => 'parquet.`${tmp}/no_rows`');
--> 1 | null
SELECT partition, record_count, file_count FROM files.db.no_rows.partitions;
--> {1} | 0 | 1
DELETE FROM files.db.no_rows WHERE p = 1;
SELECT partition, record_count, file_count FROM files.db.no_rows.partitions;
--> {1} | 0 | 1

-- writes
-- struct fields in another order
CREATE TABLE ordered_struct (id INT, st STRUCT<a: INT, b: STRING>) USING iceberg;
JAVA append ordered_struct AS SELECT named_struct('b', 'x', 'a', 1) AS st, 1 AS id;
SELECT * FROM ordered_struct;
--> 1 | {1, x}
-- a narrower type with a schema merge (#4849)
CREATE TABLE wide (id BIGINT, d DOUBLE) USING iceberg TBLPROPERTIES ('write.spark.accept-any-schema' = 'true');
JAVA append wide OPTIONS (mergeSchema=true) AS SELECT 1 AS id, CAST(1.5 AS FLOAT) AS d, 'new' AS s;
SELECT * FROM wide;
--> 1 | 1.5 | new
DESCRIBE wide;
--> d | double | null
--> id | bigint | null
--> s | string | null
-- INSERT OVERWRITE with IF NOT EXISTS
CREATE TABLE once (id INT, p INT) USING iceberg PARTITIONED BY (p);
INSERT OVERWRITE once PARTITION (p = 1) IF NOT EXISTS SELECT 1;
--> error UNSUPPORTED_FEATURE.INSERT_PARTITION_SPEC_IF_NOT_EXISTS
SELECT * FROM once;
-- a local order keeps the distribution of a partitioned table
SHOW TBLPROPERTIES once ('write.distribution-mode');
--> write.distribution-mode | Table validation.db.once does not have property: write.distribution-mode
ALTER TABLE once WRITE LOCALLY ORDERED BY id;
SHOW TBLPROPERTIES once ('write.distribution-mode');
--> write.distribution-mode | Table validation.db.once does not have property: write.distribution-mode
-- a sort order cannot be given to CREATE TABLE AS SELECT, but ORDER BY in the query works
CREATE TABLE sorted_ctas USING iceberg AS SELECT /*+ COALESCE(1) */ id FROM VALUES (3), (1), (2) AS v(id) ORDER BY id;
SELECT id FROM sorted_ctas WHERE _pos = 0;
--> 1
-- a column without a type
CREATE TABLE untyped USING iceberg TBLPROPERTIES ('format-version' = '3') AS SELECT 1 AS id, NULL AS nothing;
DESCRIBE untyped;
--> id | int | null
--> nothing | void | null
SELECT * FROM untyped;
--> 1 | null
CREATE TABLE untyped_v2 USING iceberg AS SELECT 1 AS id, NULL AS nothing;
--> error IllegalStateException: Invalid schema for v2:

-- schema changes
-- a field of a struct in an array
CREATE TABLE tour (id INT, points ARRAY<STRUCT<lon: DOUBLE, lat: DOUBLE, direction: DOUBLE>>) USING iceberg;
INSERT INTO tour VALUES (1, array(named_struct('lon', 1D, 'lat', 2D, 'direction', 3D)));
ALTER TABLE tour DROP COLUMN points.direction;
--> error INVALID_FIELD_NAME
ALTER TABLE tour DROP COLUMN points.element.direction;
SELECT * FROM tour;
--> 1 | [{1.0, 2.0}]
-- known issue: DATE cannot change to TIMESTAMP, which format version 3 allows (#14265)
CREATE TABLE promoted (d DATE) USING iceberg TBLPROPERTIES ('format-version' = '3');
ALTER TABLE promoted ALTER COLUMN d TYPE TIMESTAMP_NTZ;
--> error IllegalArgumentException: Cannot change column type: d: date -> timestamp
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
-- a new column does not make a snapshot, so time travel to that moment reads the old schema
CREATE TABLE no_snapshot (a INT) USING iceberg;
INSERT INTO no_snapshot VALUES (1);
ALTER TABLE no_snapshot ADD COLUMN b INT;
SELECT * FROM no_snapshot TIMESTAMP AS OF now();
--> 1
SELECT * FROM no_snapshot;
--> 1 | null
SELECT count(*) FROM db.no_snapshot.snapshots;
--> 1

-- maintenance
-- Hive's DROP PARTITION
ALTER TABLE once DROP PARTITION (p = 1);
--> error INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED
-- the last data leaves the disk after TRUNCATE TABLE and expire_snapshots
CREATE TABLE files.db.retained (id INT) USING iceberg;
INSERT INTO files.db.retained VALUES (1);
TRUNCATE TABLE files.db.retained;
CALL files.system.expire_snapshots(table => 'db.retained', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 1 | 0 | 0 | 1 | 1 | 0
JAVA listFiles ${tmp}/files/db/retained/data;
-- manifests of older partition specs
CREATE TABLE old_specs (a INT, b INT) USING iceberg PARTITIONED BY (a) TBLPROPERTIES ('commit.manifest-merge.enabled' = 'false');
INSERT INTO old_specs VALUES (1, 1);
INSERT INTO old_specs VALUES (2, 2);
ALTER TABLE old_specs ADD PARTITION FIELD b;
INSERT INTO old_specs VALUES (3, 3);
CALL system.rewrite_manifests(table => 'db.old_specs');
--> 0 | 0
CALL system.rewrite_manifests(table => 'db.old_specs', spec_id => 0);
--> 2 | 1
SELECT partition_spec_id, added_data_files_count + existing_data_files_count FROM db.old_specs.manifests;
--> 0 | 2
--> 1 | 1
-- a Hadoop catalog deletes the files even without PURGE
CREATE TABLE files.db.dropped (id INT) USING iceberg;
INSERT INTO files.db.dropped VALUES (1);
DROP TABLE files.db.dropped;
JAVA listFiles ${tmp}/files/db/dropped;
--> error NoSuchFileException: ${tmp}/files/db/dropped

-- UUID columns
-- known issue: UUID values are ordered as signed numbers, so range filters skip files with matching rows (#14216)
CREATE TABLE uuids (id INT) USING iceberg;
JAVA addColumn uuids OPTIONS (name=u, type=uuid);
REFRESH TABLE uuids;
INSERT INTO uuids SELECT /*+ COALESCE(1) */ * FROM VALUES (1, '00000000-0000-0000-0000-000000000001'), (2, '7fffffff-0000-0000-0000-000000000002') AS v(id, u);
INSERT INTO uuids SELECT /*+ COALESCE(1) */ * FROM VALUES (3, '80000000-0000-0000-0000-000000000003'), (4, 'ffffffff-0000-0000-0000-000000000004') AS v(id, u);
SELECT id FROM uuids WHERE u > '7fffffff-0000-0000-0000-000000000002';
SELECT id FROM uuids WHERE u < '80000000-0000-0000-0000-000000000003';
SELECT id FROM uuids WHERE u = 'ffffffff-0000-0000-0000-000000000004';
--> 4
