-- Values at the edge of a type and values that statistics and filters treat specially, from bugs reported by users
-- transforms that overflow
-- known issue: truncate of the lowest and highest numbers (#9767, #13105, #18111)
CREATE TABLE lowest (id BIGINT) USING iceberg PARTITIONED BY (truncate(10, id));
INSERT INTO lowest VALUES (-9223372036854775808), (9223372036854775807), (0);
SELECT * FROM lowest WHERE id < 0;
SELECT * FROM lowest WHERE id > 0;
--> <id>
CREATE TABLE widest (id INT) USING iceberg PARTITIONED BY (truncate(2147483647, id));
INSERT INTO widest VALUES (2147483646), (1), (-1);
SELECT * FROM widest WHERE id >= 0;
--> 1
SELECT * FROM widest WHERE id < 0;
--> -1
-- known issue: truncate of a decimal needs one more digit than the column has (#12915, #17027)
CREATE TABLE decimals (d DECIMAL(5, 2)) USING iceberg PARTITIONED BY (truncate(10, d));
INSERT INTO decimals VALUES (-999.99);
--> error IllegalArgumentException: Cannot write value as decimal(5,2), too large: -1000.00
INSERT INTO decimals VALUES (999.99);
SELECT * FROM decimals WHERE d < 0;
-- known issue: hours do not fit into an INT for years far away (#9713)
CREATE TABLE far (ts TIMESTAMP) USING iceberg PARTITIONED BY (hours(ts));
INSERT INTO far SELECT timestamp_micros(7826000000000000000);
INSERT INTO far VALUES (TIMESTAMP '2024-01-01 00:00:00');
SELECT count(*) FROM far;
--> 2
SELECT count(*) FROM far WHERE ts > TIMESTAMP '2020-01-01 00:00:00';
--> 1
-- a literal with another scale than the column (#18988)
CREATE TABLE scales (d DECIMAL(9, 2)) USING iceberg PARTITIONED BY (bucket(16, d));
INSERT INTO scales VALUES (100.00), (1.10), (2.20);
SELECT * FROM scales WHERE d = 100.0;
--> 100.00
SELECT * FROM scales WHERE d = 100;
--> 100.00
SELECT * FROM scales WHERE d IN (1.1, 2.2);
--> 1.10
--> 2.20
SELECT * FROM scales WHERE d IN (1.100, 7.000);
--> 1.10

-- bloom filters and dictionaries
-- known issue: zeros with a sign (#19753)
CREATE TABLE zeros (x DOUBLE) USING iceberg TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.x' = 'true', 'write.parquet.dict-size-bytes' = '1');
INSERT INTO zeros SELECT /*+ COALESCE(1) */ IF(id = 0, -0.0D, CAST(id AS DOUBLE)) FROM range(-50, 50);
SELECT count(*) FROM zeros WHERE x = 0.0D;
--> 0
SELECT count(*) FROM zeros WHERE x IN (0.0D, 1000.0D);
--> 0
SELECT count(*) FROM zeros WHERE x = -0.0D;
--> 1
-- a bloom filter on a nested field (#9898)
CREATE TABLE nested_bloom (st STRUCT<k: STRING, n: INT>) USING iceberg TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.st.k' = 'true');
INSERT INTO nested_bloom SELECT /*+ COALESCE(1) */ named_struct('k', concat('k', id), 'n', CAST(id AS INT)) FROM range(100);
SELECT st.n FROM nested_bloom WHERE st.k = 'k42';
--> 42
SELECT st.n FROM nested_bloom WHERE st.k = 'k42x';
-- NOT LIKE when the dictionary has only one value and the rest is NULL (#17655)
CREATE TABLE prefixes (id INT, s STRING) USING iceberg;
INSERT INTO prefixes SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'aa'), (2, 'ab'), (3, NULL) AS v(id, s);
SELECT id FROM prefixes WHERE s NOT LIKE 'a%';
SELECT id FROM prefixes WHERE s NOT LIKE 'a%' OR s IS NULL;
--> 3
SELECT id FROM prefixes WHERE NOT (s <=> 'aa');
--> 2
--> 3

-- columns that older files do not have
-- filters on a new FLOAT column with a default (#17632, #17301)
CREATE TABLE added (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO added VALUES (1), (2);
JAVA addColumn added OPTIONS (name=f, type=float, default=1.0);
REFRESH TABLE added;
SELECT * FROM added WHERE NOT isnan(f);
--> 1 | 1.0
--> 2 | 1.0
SELECT * FROM added WHERE f = 1.0;
--> 1 | 1.0
--> 2 | 1.0
SELECT * FROM added WHERE f IS NULL;
SELECT * FROM added WHERE f > 2;
-- a DECIMAL default with vectorized reads (#16502)
CREATE TABLE decimal_default (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO decimal_default VALUES (1);
JAVA addColumn decimal_default OPTIONS (name=d, type=decimal, precision=9, scale=2, default=12.34);
REFRESH TABLE decimal_default;
INSERT INTO decimal_default (id, d) VALUES (2, 56.78);
SELECT * FROM decimal_default;
--> 1 | 12.34
--> 2 | 56.78
SELECT id FROM decimal_default WHERE d = 12.34;
--> 1

-- counts and bounds
-- NULL counts of a required field in an optional struct (#17561, #13328, #12441)
CREATE TABLE addresses (id INT, address STRUCT<street: STRING NOT NULL, no: INT>) USING iceberg;
INSERT INTO addresses SELECT /*+ COALESCE(1) */ id, IF(id = 1, NULL, named_struct('street', 'main', 'no', id)) FROM VALUES (1), (2) AS v(id);
SELECT id FROM addresses WHERE address.street IS NULL;
--> 1
SELECT id FROM addresses WHERE address.no IS NULL;
--> 1
SELECT id FROM addresses WHERE address IS NOT NULL;
--> 2
SELECT readable_metrics.`address.street`.null_value_count, readable_metrics.`address.no`.null_value_count FROM db.addresses.files;
--> 1 | 1
-- aggregates of a nested field with NULL values (#9831)
SELECT max(address.no), min(address.no), count(address.no) FROM addresses;
--> 2 | 2 | 1
-- aggregates of files without bounds (#10258)
CREATE TABLE no_bounds (id INT, v INT) USING iceberg TBLPROPERTIES ('write.metadata.metrics.default' = 'counts');
INSERT INTO no_bounds VALUES (1, 5), (2, 7);
SELECT max(v), min(v), count(v) FROM no_bounds;
--> 7 | 5 | 2
SELECT max(v) FROM no_bounds WHERE id = 1;
--> 5
-- aggregates of row IDs (#18292)
CREATE TABLE lineage (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO lineage SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
SELECT max(_row_id), min(_row_id), count(_row_id) FROM lineage;
--> 2 | 0 | 3
SELECT max(_last_updated_sequence_number) FROM lineage;
--> 1
-- row IDs of ORC files with vectorized reads (#18543)
CREATE TABLE lineage_orc (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.format.default' = 'orc');
INSERT INTO lineage_orc SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
SELECT id, _row_id, _last_updated_sequence_number FROM lineage_orc;
--> 1 | 0 | 1
--> 2 | 1 | 1
--> 3 | 2 | 1
SET spark.sql.iceberg.vectorization.enabled = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT id, _row_id, _last_updated_sequence_number FROM lineage_orc;
--> 1 | 0 | 1
--> 2 | 1 | 1
--> 3 | 2 | 1
RESET spark.sql.iceberg.vectorization.enabled;
UPDATE lineage_orc SET id = 20 WHERE id = 2;
SELECT id, _row_id, _last_updated_sequence_number FROM lineage_orc;
--> 1 | 0 | 1
--> 20 | 1 | 2
--> 3 | 2 | 1

-- timestamps in Parquet files that Iceberg did not write
SET spark.sql.parquet.outputTimestampType = TIMESTAMP_MILLIS;
--> spark.sql.parquet.outputTimestampType | TIMESTAMP_MILLIS
INSERT OVERWRITE DIRECTORY '${tmp}/millis' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id, TIMESTAMP '2020-01-01 00:00:00' AS ts;
SET spark.sql.parquet.outputTimestampType = INT96;
--> spark.sql.parquet.outputTimestampType | INT96
INSERT OVERWRITE DIRECTORY '${tmp}/int96' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id, TIMESTAMP '2020-01-01 00:00:00' AS ts UNION ALL SELECT 2, TIMESTAMP '1900-01-01 00:00:00';
RESET spark.sql.parquet.outputTimestampType;
-- known issue: milliseconds (#14430, #14046, #18173, #19318)
CREATE TABLE files.db.millis (id INT, ts TIMESTAMP) USING iceberg;
CALL files.system.add_files(table => 'db.millis', source_table => 'parquet.`${tmp}/millis`');
--> 1 | null
SELECT * FROM files.db.millis;
--> 1 | 2020-01-01T00:00:00Z
SELECT id FROM files.db.millis WHERE ts = TIMESTAMP '2020-01-01 00:00:00';
SELECT id FROM files.db.millis WHERE ts >= TIMESTAMP '2019-01-01 00:00:00';
SELECT id FROM files.db.millis WHERE ts < TIMESTAMP '2019-01-01 00:00:00';
SET spark.sql.iceberg.vectorization.enabled = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT * FROM files.db.millis;
--> 1 | 2020-01-01T00:00:00Z
SELECT id FROM files.db.millis WHERE ts >= TIMESTAMP '2019-01-01 00:00:00';
RESET spark.sql.iceberg.vectorization.enabled;
-- INT96 (#13485)
CREATE TABLE files.db.int96 (id INT, ts TIMESTAMP) USING iceberg;
CALL files.system.add_files(table => 'db.int96', source_table => 'parquet.`${tmp}/int96`');
--> 2 | null
SELECT * FROM files.db.int96;
--> 1 | 2020-01-01T00:00:00Z
--> 2 | 1900-01-01T00:00:00Z
SELECT id FROM files.db.int96 WHERE ts < TIMESTAMP '1950-01-01 00:00:00';
--> 2
SET spark.sql.iceberg.vectorization.enabled = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT * FROM files.db.int96;
--> 1 | 2020-01-01T00:00:00Z
--> 2 | 1900-01-01T00:00:00Z
RESET spark.sql.iceberg.vectorization.enabled;
-- SMALLINT and TINYINT files that are read as INT and BIGINT (#16341, #10225)
INSERT OVERWRITE DIRECTORY '${tmp}/small' USING parquet SELECT /*+ COALESCE(1) */ CAST(7 AS SMALLINT) AS s, CAST(8 AS TINYINT) AS b, 9 AS i;
CREATE TABLE files.db.small (s INT, b INT, i INT) USING iceberg;
CALL files.system.add_files(table => 'db.small', source_table => 'parquet.`${tmp}/small`');
--> 1 | null
SELECT * FROM files.db.small;
--> 7 | 8 | 9
ALTER TABLE files.db.small ALTER COLUMN i TYPE BIGINT;
ALTER TABLE files.db.small ALTER COLUMN s TYPE BIGINT;
SELECT * FROM files.db.small;
--> 7 | 8 | 9
JAVA append files.db.small AS SELECT CAST(1 AS SMALLINT) AS s, CAST(2 AS TINYINT) AS b, CAST(3 AS BIGINT) AS i;
SELECT * FROM files.db.small;
--> 1 | 2 | 3
--> 7 | 8 | 9

-- a column that was renamed before files with the old name were added (#11650)
INSERT OVERWRITE DIRECTORY '${tmp}/old_name' USING parquet SELECT /*+ COALESCE(1) */ 1 AS id, 'a' AS old;
CREATE TABLE files.db.renamed (id INT, old STRING) USING iceberg;
CALL files.system.add_files(table => 'db.renamed', source_table => 'parquet.`${tmp}/old_name`');
--> 1 | null
ALTER TABLE files.db.renamed RENAME COLUMN old TO new;
SELECT * FROM files.db.renamed;
--> 1 | a
CALL files.system.add_files(table => 'db.renamed', source_table => 'parquet.`${tmp}/old_name`', check_duplicate_files => false);
--> 1 | null
SELECT * FROM files.db.renamed;
--> 1 | a
--> 1 | a

-- metadata tables
-- filters on the content of delete files (#17439)
CREATE TABLE contents (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO contents SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
DELETE FROM contents WHERE id = 1;
SELECT data_file.content FROM db.contents.entries WHERE data_file.content != 2;
--> 0
--> 1
SELECT data_file.content FROM db.contents.all_entries WHERE data_file.content NOT IN (2);
--> 0
--> 1
-- UUID values in readable metrics (#13077, #11085)
CREATE TABLE uuids (id INT) USING iceberg;
JAVA addColumn uuids OPTIONS (name=u, type=uuid);
REFRESH TABLE uuids;
INSERT INTO uuids VALUES (1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7');
SELECT readable_metrics.u.lower_bound FROM db.uuids.all_files;
--> error ClassCastException: Cannot cast java.util.UUID to java.lang.CharSequence
--> since 4.2: The Iceberg 4.2 module converts UUID values in partitions and metrics, but still cannot sort manifests by them
--> <uuid>
SELECT id FROM uuids WHERE u = 'f79c3e09-677c-4bbd-a479-3f349cb785e7';
--> 1
-- known issue: rewrite_manifests with a UUID partition field (#13703)
ALTER TABLE uuids ADD PARTITION FIELD u;
INSERT INTO uuids VALUES (2, 'a79c3e09-677c-4bbd-a479-3f349cb785e7');
INSERT INTO uuids VALUES (3, 'b79c3e09-677c-4bbd-a479-3f349cb785e7');
CALL system.rewrite_manifests(table => 'db.uuids', use_caching => false);
--> error IllegalArgumentException: Wrong class, expected java.lang.CharSequence, but was java.util.UUID, for object: <uuid>
--> since 4.2: The Iceberg 4.2 module converts UUID values in partitions and metrics, but still cannot sort manifests by them
--> error UnsupportedOperationException: Not a supported type: uuid
SELECT * FROM uuids;
--> 1 | <uuid>
--> 2 | <uuid>
--> 3 | <uuid>
