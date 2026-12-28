-- Maintenance procedures on tables that are easy to get wrong, from bugs reported by users
-- copies of tables
-- a table whose old delete files were compacted and expired (#17498, #16662, #12586)
CREATE TABLE files.db.compacted (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO files.db.compacted SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
DELETE FROM files.db.compacted WHERE id = 1;
CALL files.system.rewrite_data_files(table => 'db.compacted', options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'));
--> 1 | 1 | <bytes> | 0 | 1
CALL files.system.expire_snapshots(table => 'db.compacted', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 1 | 1 | 0 | 3 | 3 | 0
CALL files.system.rewrite_table_path(table => 'db.compacted', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/compacted');
--> v6.metadata.json | ${tmp}/compacted/file-list | 2 | 0
-- several tags on snapshots with the same delete file (#14814)
CREATE TABLE files.db.tagged (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO files.db.tagged SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
DELETE FROM files.db.tagged WHERE id = 1;
ALTER TABLE files.db.tagged CREATE TAG one;
INSERT INTO files.db.tagged VALUES (4);
CALL files.system.rewrite_manifests('db.tagged');
--> 2 | 1
ALTER TABLE files.db.tagged CREATE TAG two;
CALL files.system.rewrite_table_path(table => 'db.tagged', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/tagged');
--> v7.metadata.json | ${tmp}/tagged/file-list | 4 | 1
-- deletion vectors (#13671)
CREATE TABLE files.db.vectors (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read');
INSERT INTO files.db.vectors SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
DELETE FROM files.db.vectors WHERE id = 1;
CALL files.system.rewrite_table_path(table => 'db.vectors', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/vectors');
--> v3.metadata.json | ${tmp}/vectors/file-list | 2 | 1

-- delete files that no longer apply
-- the data file is gone but the partition has older files (#17203)
CREATE TABLE dangling (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'file', 'write.update.mode' = 'copy-on-write');
INSERT INTO dangling SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 1) AS v(id, p);
INSERT INTO dangling SELECT /*+ COALESCE(1) */ * FROM VALUES (3, 1), (4, 1) AS v(id, p);
DELETE FROM dangling WHERE id = 3;
UPDATE dangling SET id = 5 WHERE id = 4;
SELECT count(*) FROM db.dangling.delete_files;
--> 1
CALL system.rewrite_data_files(table => 'db.dangling', options => map('remove-dangling-deletes', 'true', 'min-input-files', '100', 'min-file-size-bytes', '1', 'target-file-size-bytes', '100000', 'max-file-size-bytes', '200000'));
--> 0 | 0 | <bytes> | 0 | 1
SELECT count(*) FROM db.dangling.delete_files;
--> 0
SELECT * FROM dangling;
--> 1 | 1
--> 2 | 1
--> 5 | 1
-- known issue: a column named partition (#14056)
CREATE TABLE partition_column (id INT, partition INT) USING iceberg PARTITIONED BY (partition) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'file');
INSERT INTO partition_column SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 1), (3, 1) AS v(id, p);
DELETE FROM partition_column WHERE id = 1;
CALL system.rewrite_position_delete_files(table => 'db.partition_column', options => map('rewrite-all', 'true'));
--> error IllegalArgumentException: Cannot create identity partition sourced from different field in schema: partition
SELECT * FROM partition_column;
--> 2 | 1
--> 3 | 1
-- an old partition field on a column that comes after an array (#14619)
CREATE TABLE after_array (names ARRAY<STRING>, ok BOOLEAN, ts TIMESTAMP) USING iceberg PARTITIONED BY (ok, hours(ts)) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO after_array SELECT /*+ COALESCE(1) */ * FROM VALUES (array('a'), true, TIMESTAMP '2024-01-01 00:00:00'), (array('b'), true, TIMESTAMP '2024-01-01 00:00:00') AS v(names, ok, ts);
DELETE FROM after_array WHERE names[0] = 'a';
ALTER TABLE after_array DROP PARTITION FIELD ok;
CALL system.rewrite_position_delete_files(table => 'db.after_array', options => map('rewrite-all', 'true'));
--> 1 | 1 | <bytes> | <bytes>
SELECT * FROM after_array;
--> [b] | true | 2024-01-01T00:00:00Z

-- choosing and sorting files
-- a filter with another case (#11438)
CREATE TABLE cases (id INT, end_dt STRING) USING iceberg PARTITIONED BY (truncate(6, end_dt));
INSERT INTO cases VALUES (1, '20240101');
INSERT INTO cases VALUES (2, '20240102');
CALL system.rewrite_data_files(table => 'db.cases', where => 'END_DT > "202301"', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
SELECT count(*) FROM db.cases.files;
--> 1
-- a filter with rewrite-all keeps every row once (#14667, #11014)
CREATE TABLE filtered (id INT) USING iceberg;
INSERT INTO filtered SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
INSERT INTO filtered SELECT /*+ COALESCE(1) */ * FROM VALUES (4), (5) AS v(id);
CALL system.rewrite_data_files(table => 'db.filtered', strategy => 'sort', sort_order => 'id ASC NULLS FIRST', where => 'id IN (1, 2)', options => map('rewrite-all', 'true'));
--> 1 | 1 | <bytes> | 0 | 0
SELECT * FROM filtered;
--> 1
--> 2
--> 3
--> 4
--> 5
SELECT count(*) FROM db.filtered.files;
--> 2
-- Z-order by DATE (#14091) and BINARY with NULL (#10022)
CREATE TABLE curves (d DATE, b BINARY, st STRUCT<v: INT>, n DOUBLE) USING iceberg;
INSERT INTO curves VALUES (DATE '2024-01-01', X'01', named_struct('v', 1), -1.5), (DATE '1960-01-01', NULL, named_struct('v', 2), 2.5);
CALL system.rewrite_data_files(table => 'db.curves', strategy => 'sort', sort_order => 'zorder(d, n)', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
CALL system.rewrite_data_files(table => 'db.curves', strategy => 'sort', sort_order => 'zorder(b, n)', options => map('rewrite-all', 'true'));
--> 1 | 1 | <bytes> | 0 | 0
-- known issue: Z-order by a nested field (#10017)
CALL system.rewrite_data_files(table => 'db.curves', strategy => 'sort', sort_order => 'zorder(st.v, n)', options => map('rewrite-all', 'true'));
--> error IllegalArgumentException: st.v does not exist. Available: d, b, st, n
--> since 4.0: Spark resolves the column and reports FIELD_NOT_FOUND
--> error FIELD_NOT_FOUND
SELECT * FROM curves;
--> 1960-01-01 | null | {2} | 2.5
--> 2024-01-01 | 0x01 | {1} | -1.5
-- known issue: files that are too small but cannot be packed better are rewritten every time (#19142)
CREATE TABLE packed (id BIGINT, s STRING) USING iceberg;
INSERT INTO packed SELECT /*+ COALESCE(1) */ id, sha2(CAST(id AS STRING), 256) FROM range(0, 1000);
INSERT INTO packed SELECT /*+ COALESCE(1) */ id, sha2(CAST(id AS STRING), 256) FROM range(1000, 2000);
CALL system.rewrite_data_files(table => 'db.packed', options => map('min-input-files', '2', 'target-file-size-bytes', '60000', 'min-file-size-bytes', '45000', 'max-file-size-bytes', '108000'));
--> 2 | 2 | <bytes> | 0 | 0
CALL system.rewrite_data_files(table => 'db.packed', options => map('min-input-files', '2', 'target-file-size-bytes', '60000', 'min-file-size-bytes', '45000', 'max-file-size-bytes', '108000'));
--> 2 | 2 | <bytes> | 0 | 0
-- partial progress with fewer groups than commits does not count as failed (#16971, #12076)
CREATE TABLE progress (id INT, p INT) USING iceberg PARTITIONED BY (p);
INSERT INTO progress VALUES (1, 1), (2, 2);
INSERT INTO progress VALUES (3, 1), (4, 2);
CALL system.rewrite_data_files(table => 'db.progress', options => map('partial-progress.enabled', 'true', 'partial-progress.max-commits', '10', 'partial-progress.max-failed-commits', '0', 'rewrite-all', 'true'));
--> 4 | 2 | <bytes> | 0 | 0
SELECT operation FROM db.progress.snapshots;
--> append
--> append
--> replace
--> replace

-- statistics
-- known issue: partition statistics that are updated after the partitioning changed (#18937, #12168)
CREATE TABLE files.db.evolved (id INT, part INT) USING iceberg PARTITIONED BY (part);
INSERT INTO files.db.evolved SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 1), (3, 2) AS v(id, part);
CALL files.system.compute_partition_stats('db.evolved');
--> ${tmp}/files/db/evolved/metadata/partition-stats-<id>-<uuid>.parquet
ALTER TABLE files.db.evolved DROP PARTITION FIELD part;
ALTER TABLE files.db.evolved ADD PARTITION FIELD bucket(4, id);
INSERT INTO files.db.evolved SELECT /*+ COALESCE(1) */ id, 9 FROM VALUES (10), (11), (12), (13) AS v(id);
CALL files.system.compute_partition_stats('db.evolved');
--> ${tmp}/files/db/evolved/metadata/partition-stats-<id>-<uuid>.parquet
INSERT INTO files.db.evolved SELECT /*+ COALESCE(1) */ id, 9 FROM VALUES (10), (11), (12), (13) AS v(id);
LET stats = CALL files.system.compute_partition_stats('db.evolved');
SELECT partition, spec_id, data_record_count FROM parquet.`${stats}`;
--> {1, null} | 0 | 2
--> {2, null} | 0 | 1
--> {null, 0} | 2 | 2
--> {null, 1} | 2 | 1
--> {null, 3} | 2 | 1
--> {null, 3} | 2 | 1
SELECT partition, spec_id, record_count FROM files.db.evolved.partitions;
--> {1, null} | 0 | 2
--> {2, null} | 0 | 1
--> {null, 0} | 2 | 4
--> {null, 1} | 2 | 2
--> {null, 3} | 2 | 2

-- partitions with NULL in several specs (#12529)
CREATE TABLE null_specs (a INT, b INT) USING iceberg PARTITIONED BY (a);
INSERT INTO null_specs VALUES (NULL, NULL);
ALTER TABLE null_specs ADD PARTITION FIELD b;
INSERT INTO null_specs VALUES (NULL, NULL);
SELECT partition, spec_id, record_count FROM db.null_specs.partitions;
--> {null, null} | 0 | 1
--> {null, null} | 1 | 1

-- the partitions table after every row of a partition was deleted (#13207, #6257)
CREATE TABLE emptied (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read');
INSERT INTO emptied VALUES (1, 1), (2, 2);
DELETE FROM emptied WHERE p = 1;
UPDATE emptied SET p = 3 WHERE p = 2;
SELECT partition, record_count, position_delete_record_count FROM db.emptied.partitions;
--> {2} | 1 | 1
--> {3} | 1 | 0
-- known issue: total-records after position deletes (#12823)
SELECT operation, summary['total-records'], summary['total-position-deletes'] FROM db.emptied.snapshots;
--> append | 2 | 0
--> delete | 1 | 0
--> overwrite | 2 | 1
-- known issue: the partition column of an unpartitioned table (#11105)
CREATE TABLE unpartitioned (id INT) USING iceberg;
INSERT INTO unpartitioned VALUES (1);
SELECT partition FROM db.unpartitioned.partitions;
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
SELECT file_count FROM db.unpartitioned.partitions;
--> 1

-- importing files
-- known issue: NULL in a column that is NOT NULL (#10742)
INSERT OVERWRITE DIRECTORY '${tmp}/nulls' USING parquet SELECT CAST(NULL AS INT) AS x;
CREATE TABLE files.db.not_null (x INT NOT NULL) USING iceberg;
CALL files.system.add_files(table => 'db.not_null', source_table => 'parquet.`${tmp}/nulls`');
--> 1 | null
SELECT * FROM files.db.not_null;
--> 0
-- with more than one thread (#11147)
CREATE TABLE spark_catalog.default.many (id INT, p INT) USING parquet PARTITIONED BY (p);
INSERT INTO spark_catalog.default.many VALUES (1, 1), (2, 2), (3, 3), (4, NULL);
CREATE TABLE files.db.many (id INT, p INT) USING iceberg PARTITIONED BY (p);
CALL files.system.add_files(table => 'db.many', source_table => 'spark_catalog.default.many', parallelism => 2);
--> 4 | null
SELECT * FROM files.db.many;
--> 1 | 1
--> 2 | 2
--> 3 | 3
--> 4 | null
-- a NULL partition of a Hive table (#15332)
CALL spark_catalog.system.migrate(table => 'spark_catalog.default.many', drop_backup => true);
--> 4
SELECT * FROM spark_catalog.default.many WHERE p IS NULL;
--> 4 | null
SELECT count(*) FROM spark_catalog.default.many WHERE p IS NOT NULL;
--> 3
DROP TABLE spark_catalog.default.many;
-- known issue: timestamps in ORC files (#9784)
CREATE TABLE spark_catalog.default.orc_times (ts TIMESTAMP) USING orc;
INSERT INTO spark_catalog.default.orc_times VALUES (TIMESTAMP '2024-01-01 00:00:00');
CALL spark_catalog.system.migrate(table => 'spark_catalog.default.orc_times', drop_backup => true);
--> 1
SELECT * FROM spark_catalog.default.orc_times;
--> error IllegalArgumentException: Can not promote TIMESTAMP type to TIMESTAMP
DROP TABLE spark_catalog.default.orc_times;
-- known issue: variants (#14123)
CREATE TABLE spark_catalog.default.variants (id INT, v VARIANT) USING parquet;
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO spark_catalog.default.variants SELECT 1, parse_json('{"a": 1}');
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
CALL spark_catalog.system.snapshot(source_table => 'spark_catalog.default.variants', table => 'spark_catalog.default.variants_snapshot', properties => map('format-version', '3'));
--> error NoSuchTableException: Cannot find source table 'default.variants'
--> since 4.0: Spark added the VARIANT type
--> error InvalidObjectException: Invalid column type: unknown
SELECT id, to_json(v) FROM spark_catalog.default.variants_snapshot;
--> error TABLE_OR_VIEW_NOT_FOUND
DROP TABLE IF EXISTS spark_catalog.default.variants_snapshot;
DROP TABLE IF EXISTS spark_catalog.default.variants;
-- manifests have the format version of the table (#14162, #13667)
CREATE TABLE files.db.versions (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '2');
CALL files.system.add_files(table => 'db.versions', source_table => 'parquet.`${tmp}/nulls`');
--> 1 | null
SELECT content, sequence_number FROM files.db.versions.entries LATERAL VIEW explode(array(data_file.content)) c AS content;
--> 0 | 1

-- files know the sort order that they were written with (#13634)
CREATE TABLE sorted (id INT) USING iceberg;
ALTER TABLE sorted WRITE ORDERED BY id;
INSERT INTO sorted VALUES (2), (1);
CALL system.rewrite_data_files(table => 'db.sorted', strategy => 'sort', options => map('rewrite-all', 'true'));
--> 1 | 1 | <bytes> | 0 | 0
SELECT sort_order_id FROM db.sorted.files;
--> 1
