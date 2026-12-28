-- Partition values of every type and transform, in paths, metadata, filters and deletes
CREATE TABLE src (id INT, b BOOLEAN, i INT, l BIGINT, dec DECIMAL(9, 2), s STRING, bin BINARY, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg;
INSERT INTO src VALUES
  (1, true, -5, 10000000000L, 1.25BD, 'a b/ü=%', X'00FF', DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP_NTZ '1969-12-31 23:59:59'),
  (2, false, 100, -1L, -10.00BD, '', X'', DATE '2024-02-29', TIMESTAMP '2024-02-29 12:30:00', TIMESTAMP_NTZ '2024-02-29 12:30:00'),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
CREATE TABLE identities (id INT, b BOOLEAN, i INT, l BIGINT, dec DECIMAL(9, 2), s STRING, bin BINARY, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg PARTITIONED BY (b, i, l, dec, s, bin, dt, ts, ntz) TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read');
INSERT INTO identities SELECT * FROM src;
SELECT * FROM identities;
--> 1 | true | -5 | 10000000000 | 1.25 | a b/ü=% | 0x00ff | 1969-12-31 | 1969-12-31T23:59:59.999999Z | 1969-12-31T23:59:59
--> 2 | false | 100 | -1 | -10.00 |  | 0x | 2024-02-29 | 2024-02-29T12:30:00Z | 2024-02-29T12:30
--> 3 | null | null | null | null | null | null | null | null | null
SELECT partition FROM db.identities.files;
--> {false, 100, -1, -10.00, , 0x, 2024-02-29, 2024-02-29T12:30:00Z, 2024-02-29T12:30}
--> {null, null, null, null, null, null, null, null, null}
--> {true, -5, 10000000000, 1.25, a b/ü=%, 0x00ff, 1969-12-31, 1969-12-31T23:59:59.999999Z, 1969-12-31T23:59:59}
SELECT regexp_extract(file_path, 'data/(.*)/[^/]*$', 1) FROM db.identities.files;
--> b=false/i=100/l=-1/dec=-10.00/s=/bin=/dt=2024-02-29/ts=2024-02-29T12%3A30%3A00%2B00%3A00/ntz=2024-02-29T12%3A30%3A00
--> b=null/i=null/l=null/dec=null/s=null/bin=null/dt=null/ts=null/ntz=null
--> b=true/i=-5/l=10000000000/dec=1.25/s=a+b%2F%C3%BC%3D%25/bin=AP8%3D/dt=1969-12-31/ts=1969-12-31T23%3A59%3A59.999999%2B00%3A00/ntz=1969-12-31T23%3A59%3A59
SELECT id, _partition FROM identities;
--> 1 | {true, -5, 10000000000, 1.25, a b/ü=%, 0x00ff, 1969-12-31, 1969-12-31T23:59:59.999999Z, 1969-12-31T23:59:59}
--> 2 | {false, 100, -1, -10.00, , 0x, 2024-02-29, 2024-02-29T12:30:00Z, 2024-02-29T12:30}
--> 3 | {null, null, null, null, null, null, null, null, null}
SELECT id FROM identities WHERE dec = 1.25 AND bin = X'00FF' AND s = 'a b/ü=%';
--> 1
SELECT id FROM identities WHERE ts < TIMESTAMP '1970-01-01 00:00:00' AND ntz < TIMESTAMP_NTZ '1970-01-01 00:00:00' AND dt < DATE '1970-01-01';
--> 1
SELECT id FROM identities WHERE bin IS NULL AND b IS NULL;
--> 3
UPDATE identities SET id = id + 10 WHERE i > 0;
DELETE FROM identities WHERE ts = TIMESTAMP '1969-12-31 23:59:59.999999';
SELECT id, dt FROM identities;
--> 12 | 2024-02-29
--> 3 | null
CREATE TABLE transforms (id INT, b BOOLEAN, i INT, l BIGINT, dec DECIMAL(9, 2), s STRING, bin BINARY, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg PARTITIONED BY (bucket(16, i), truncate(10, l), truncate(100, dec), bucket(16, dec), truncate(2, s), bucket(16, bin), years(dt), months(ts), hours(ntz)) TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read');
INSERT INTO transforms SELECT * FROM src;
SELECT * FROM transforms;
--> 1 | true | -5 | 10000000000 | 1.25 | a b/ü=% | 0x00ff | 1969-12-31 | 1969-12-31T23:59:59.999999Z | 1969-12-31T23:59:59
--> 2 | false | 100 | -1 | -10.00 |  | 0x | 2024-02-29 | 2024-02-29T12:30:00Z | 2024-02-29T12:30
--> 3 | null | null | null | null | null | null | null | null | null
SELECT partition FROM db.transforms.files;
--> {0, -10, -10.00, 10, , 0, 54, 649, 474780}
--> {14, 10000000000, 1.00, 6, a , 4, -1, -1, -1}
--> {null, null, null, null, null, null, null, null, null}
SELECT regexp_extract(file_path, 'data/(.*)/[^/]*$', 1) FROM db.transforms.files;
--> i_bucket=0/l_trunc=-10/dec_trunc=-10.00/dec_bucket=10/s_trunc=/bin_bucket=0/dt_year=2024/ts_month=2024-02/ntz_hour=2024-02-29-12
--> i_bucket=14/l_trunc=10000000000/dec_trunc=1.00/dec_bucket=6/s_trunc=a+/bin_bucket=4/dt_year=1969/ts_month=1969-12/ntz_hour=1969-12-31-23
--> i_bucket=null/l_trunc=null/dec_trunc=null/dec_bucket=null/s_trunc=null/bin_bucket=null/dt_year=null/ts_month=null/ntz_hour=null
SELECT id FROM transforms WHERE i = 100 AND l = -1 AND s = '' AND dt = DATE '2024-02-29';
--> 2
SELECT id FROM transforms WHERE ts BETWEEN TIMESTAMP '1969-12-31 00:00:00' AND TIMESTAMP '1970-01-01 00:00:00';
--> 1
UPDATE transforms SET id = id + 10 WHERE i > 0;
DELETE FROM transforms WHERE ntz < TIMESTAMP_NTZ '1970-01-01 00:00:00';
SELECT id, dt FROM transforms;
--> 12 | 2024-02-29
INSERT OVERWRITE transforms SELECT * FROM src WHERE id = 1;
CALL system.rewrite_data_files(table => 'db.transforms', options => map('rewrite-all', 'true'));
--> 1 | 1 | <bytes> | 0 | 0
SELECT id, dt FROM transforms;
--> 1 | 1969-12-31
-- known issue: add_files cannot import tables that are partitioned by a timestamp
CREATE TABLE spark_catalog.default.parquet_by_time (id INT, ts TIMESTAMP) USING parquet PARTITIONED BY (ts);
INSERT INTO spark_catalog.default.parquet_by_time VALUES (1, TIMESTAMP '2024-01-01 10:00:00'), (2, TIMESTAMP '2024-01-02 10:00:00.5'), (3, NULL);
CREATE NAMESPACE files.db;
CREATE TABLE files.db.imported (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (ts);
CALL files.system.add_files(table => 'db.imported', source_table => 'spark_catalog.default.parquet_by_time', partition_filter => map('ts', '2024-01-01 10:00:00'));
--> error UnsupportedOperationException: Unsupported type for fromPartitionString: timestamptz
SELECT * FROM files.db.imported;
CALL files.system.add_files(table => 'db.imported', source_table => 'spark_catalog.default.parquet_by_time', check_duplicate_files => false);
--> error UnsupportedOperationException: Unsupported type for fromPartitionString: timestamptz
SELECT * FROM files.db.imported;
DROP TABLE spark_catalog.default.parquet_by_time;
-- bounds of types that only format version 3 has
CREATE TABLE v3 (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO v3 SELECT 1, parse_json('{"a": 1, "b": [1, 2]}');
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
SELECT readable_metrics.id.lower_bound, value_counts FROM db.v3.files;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> 1 | {1=1, 2=1}
SELECT count(*) FROM (SELECT * FROM db.v3.files);
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> 1
-- a larger advisory size gives fewer files
CREATE TABLE many (id BIGINT, p INT) USING iceberg PARTITIONED BY (p);
INSERT INTO many SELECT id, id % 2 FROM range(100000);
SELECT count(*) FROM db.many.files;
--> 2
ALTER TABLE many SET TBLPROPERTIES ('write.spark.advisory-partition-size-bytes' = '1000');
INSERT OVERWRITE many SELECT id, id % 2 FROM range(100000);
SELECT count(*) > 2 FROM db.many.files;
--> true
