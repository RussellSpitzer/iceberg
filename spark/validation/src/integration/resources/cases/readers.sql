-- File layouts and settings that take other paths in the readers and writers
CREATE TABLE base (id INT, l BIGINT, s STRING, dec DECIMAL(20, 4), b BINARY, dt DATE, ts TIMESTAMP, arr ARRAY<INT>, st STRUCT<x: INT, y: STRING>) USING iceberg;
INSERT INTO base SELECT /*+ COALESCE(1) */ id, IF(id % 7 = 0, NULL, id * 1000), IF(id % 5 = 0, NULL, concat('s', id % 50)), id / 4, CAST(CAST(id AS STRING) AS BINARY), date_add(DATE '2020-01-01', CAST(id AS INT)), timestamp_seconds(id * 100000), IF(id % 3 = 0, NULL, array(CAST(id AS INT), NULL)), named_struct('x', CAST(id AS INT), 'y', IF(id % 2 = 0, NULL, 'y')) FROM range(5000);
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM base;
--> 5000 | 8A1B9BAA4251749B
-- many row groups and pages, no dictionary, and a dictionary that falls back to plain pages
CREATE TABLE plain USING iceberg TBLPROPERTIES ('write.parquet.row-group-size-bytes' = '20000', 'write.parquet.row-group-check-min-record-count' = '100', 'write.parquet.row-group-check-max-record-count' = '100', 'write.parquet.page-row-limit' = '50', 'write.parquet.dict-size-bytes' = '1') AS SELECT * FROM base;
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM plain;
--> 5000 | 8A1B9BAA4251749B
CREATE TABLE batches USING iceberg AS SELECT id, l, s FROM base WHERE id < 20;
-- known issue: split_offsets is null unless file_size_in_bytes is selected as well
SELECT split_offsets FROM db.batches.files;
--> null
SELECT split_offsets, file_size_in_bytes FROM db.batches.files;
--> [4] | <bytes>
SELECT size(split_offsets) > 5, file_size_in_bytes FROM db.plain.files;
--> true | <bytes>
CREATE TABLE fallback USING iceberg TBLPROPERTIES ('write.parquet.dict-size-bytes' = '1000') AS SELECT * FROM base;
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM fallback;
--> 5000 | 8A1B9BAA4251749B
JAVA load validation.db.batches OPTIONS (batch-size=7);
--> 0 | null | null
--> 1 | 1000 | s1
--> 10 | 10000 | null
--> 11 | 11000 | s11
--> 12 | 12000 | s12
--> 13 | 13000 | s13
--> 14 | null | s14
--> 15 | 15000 | null
--> 16 | 16000 | s16
--> 17 | 17000 | s17
--> 18 | 18000 | s18
--> 19 | 19000 | s19
--> 2 | 2000 | s2
--> 3 | 3000 | s3
--> 4 | 4000 | s4
--> 5 | 5000 | null
--> 6 | 6000 | s6
--> 7 | null | s7
--> 8 | 8000 | s8
--> 9 | 9000 | s9
JAVA load validation.db.batches OPTIONS (vectorization-enabled=false);
--> 0 | null | null
--> 1 | 1000 | s1
--> 10 | 10000 | null
--> 11 | 11000 | s11
--> 12 | 12000 | s12
--> 13 | 13000 | s13
--> 14 | null | s14
--> 15 | 15000 | null
--> 16 | 16000 | s16
--> 17 | 17000 | s17
--> 18 | 18000 | s18
--> 19 | 19000 | s19
--> 2 | 2000 | s2
--> 3 | 3000 | s3
--> 4 | 4000 | s4
--> 5 | 5000 | null
--> 6 | 6000 | s6
--> 7 | null | s7
--> 8 | 8000 | s8
--> 9 | 9000 | s9
SELECT count(*), sum(l), count(s) FROM plain WHERE id BETWEEN 1000 AND 1100;
--> 101 | 90300000 | 80
SELECT id, _pos FROM plain WHERE id IN (17, 4999);
--> 17 | 17
--> 4999 | 4999
-- a split per row group
SET `spark.sql.iceberg.read.split-size` = 1000;
--> spark.sql.iceberg.read.split-size | 1000
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM plain;
--> 5000 | 8A1B9BAA4251749B
SELECT id, _pos FROM plain WHERE id IN (17, 4999);
--> 17 | 17
--> 4999 | 4999
RESET `spark.sql.iceberg.read.split-size`;
CREATE TABLE bloom USING iceberg TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.s' = 'true', 'write.parquet.bloom-filter-enabled.column.id' = 'true', 'write.parquet.row-group-size-bytes' = '20000', 'write.parquet.row-group-check-min-record-count' = '100', 'write.parquet.row-group-check-max-record-count' = '100') AS SELECT * FROM base;
SELECT id, s FROM bloom WHERE s = 's17' AND id < 100;
--> 17 | s17
--> 67 | s17
SELECT count(*) FROM bloom WHERE s = 'missing';
--> 0
SELECT id FROM bloom WHERE id = 1234;
--> 1234
CREATE TABLE orc_bloom USING iceberg TBLPROPERTIES ('write.format.default' = 'orc', 'write.orc.bloom.filter.columns' = 's', 'write.orc.stripe-size-bytes' = '20000') AS SELECT * FROM base;
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM orc_bloom;
--> 5000 | 8A1B9BAA4251749B
SELECT id, s FROM orc_bloom WHERE s = 's17' AND id < 100;
--> 17 | s17
--> 67 | s17
CREATE TABLE avro USING iceberg TBLPROPERTIES ('write.format.default' = 'avro') AS SELECT * FROM base;
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM avro;
--> 5000 | 8A1B9BAA4251749B
SET `spark.sql.iceberg.vectorization.enabled` = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM plain;
--> 5000 | 8A1B9BAA4251749B
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM fallback;
--> 5000 | 8A1B9BAA4251749B
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM orc_bloom;
--> 5000 | 8A1B9BAA4251749B
RESET `spark.sql.iceberg.vectorization.enabled`;
-- files that roll over at a target size
CREATE TABLE rolling USING iceberg TBLPROPERTIES ('write.target-file-size-bytes' = '10000', 'write.parquet.row-group-size-bytes' = '5000', 'write.parquet.row-group-check-min-record-count' = '100', 'write.parquet.row-group-check-max-record-count' = '100') AS SELECT * FROM base;
SELECT count(*) > 1, sum(record_count) FROM db.rolling.files;
--> true | 5000
SELECT count(*), hex(bit_xor(xxhash64(*))) FROM rolling;
--> 5000 | 8A1B9BAA4251749B
-- position deletes per file and per partition, and deletion vectors, with and without the executor cache
CREATE TABLE deletes USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'partition') AS SELECT * FROM rolling;
DELETE FROM deletes WHERE id % 3 = 0;
SELECT count(*), sum(id) FROM deletes;
--> 3333 | 8331667
SELECT count(*) FROM db.deletes.delete_files;
--> 1
ALTER TABLE deletes SET TBLPROPERTIES ('write.delete.granularity' = 'file');
DELETE FROM deletes WHERE id % 5 = 0;
SELECT count(*), sum(id) FROM deletes;
--> 2667 | 6668332
SELECT count(*) FROM db.deletes.delete_files;
--> 14
ALTER TABLE deletes SET TBLPROPERTIES ('format-version' = '3');
DELETE FROM deletes WHERE id % 7 = 0;
SELECT count(*), sum(id) FROM deletes;
--> 2286 | 5715723
SELECT file_format, count(*) > 0 FROM db.deletes.delete_files GROUP BY file_format;
--> PARQUET | true
--> PUFFIN | true
SET `spark.sql.iceberg.executor-cache.enabled` = false;
--> spark.sql.iceberg.executor-cache.enabled | false
SELECT count(*), sum(id) FROM deletes;
--> 2286 | 5715723
RESET `spark.sql.iceberg.executor-cache.enabled`;
SET `spark.sql.iceberg.executor-cache.locality.enabled` = true;
--> spark.sql.iceberg.executor-cache.locality.enabled | true
SELECT count(*), sum(id) FROM deletes;
--> 2286 | 5715723
SET `spark.sql.iceberg.executor-cache.max-entry-size` = 1;
--> spark.sql.iceberg.executor-cache.max-entry-size | 1
SELECT count(*), sum(id) FROM deletes;
--> 2286 | 5715723
SELECT id, _deleted, _pos FROM deletes WHERE id < 8;
--> 0 | true | 0
--> 1 | false | 1
--> 2 | false | 2
--> 3 | true | 3
--> 4 | false | 4
--> 5 | true | 5
--> 6 | true | 6
--> 7 | true | 7
-- compression settings
CREATE TABLE codecs (id INT, data STRING) USING iceberg;
JAVA append validation.db.codecs OPTIONS (compression-codec=zstd, compression-level=3) AS SELECT 1 AS id, 'a' AS data;
JAVA append validation.db.codecs OPTIONS (compression-codec=uncompressed) AS SELECT 2 AS id, 'b' AS data;
JAVA append validation.db.codecs OPTIONS (compression-codec=unknown) AS SELECT 3 AS id, 'c' AS data;
--> error IllegalArgumentException: Unsupported compression codec: unknown
JAVA append validation.db.codecs OPTIONS (write-format=orc, compression-codec=zlib, compression-strategy=compression) AS SELECT 4 AS id, 'd' AS data;
JAVA append validation.db.codecs OPTIONS (write-format=avro, compression-codec=snappy) AS SELECT 5 AS id, 'e' AS data;
SELECT * FROM codecs;
--> 1 | a
--> 2 | b
--> 4 | d
--> 5 | e
