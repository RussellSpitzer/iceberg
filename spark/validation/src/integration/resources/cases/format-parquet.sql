-- Every type, projection, filter and delete on parquet files
CREATE TABLE t (
  id INT, b BOOLEAN, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(9, 2), big DECIMAL(38, 10), s STRING, bin BINARY, dt DATE,
  ts TIMESTAMP, ntz TIMESTAMP_NTZ, arr ARRAY<STRUCT<x: INT, y: STRING>>, m MAP<STRING, ARRAY<INT>>, st STRUCT<a: INT, n: STRUCT<z: DATE>>)
USING iceberg TBLPROPERTIES ('write.format.default' = 'parquet', 'format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read');
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES
  (1, true, 1L, 1.5F, 2.5D, 1.25BD, 12345678901234567890.12BD, 'one', X'01', DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999',
   TIMESTAMP_NTZ '1500-01-01 00:00:00', array(named_struct('x', 1, 'y', 'a')), map('k', array(1, 2)), named_struct('a', 1, 'n', named_struct('z', DATE '2024-01-01'))),
  (2, false, -1L, float('NaN'), double('-Infinity'), -1.25BD, -0.0000000001BD, '', X'', DATE '9999-12-31', TIMESTAMP '9999-12-31 00:00:00',
   TIMESTAMP_NTZ '2024-01-01 00:00:00', array(), map(), named_struct('a', NULL, 'n', NULL)),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
  AS v(id, b, l, f, d, dec, big, s, bin, dt, ts, ntz, arr, m, st);
SELECT * FROM t;
--> 1 | true | 1 | 1.5 | 2.5 | 1.25 | 12345678901234567890.1200000000 | one | 0x01 | 1969-12-31 | 1969-12-31T23:59:59.999999Z | 1500-01-01T00:00 | [{1, a}] | {k=[1, 2]} | {1, {2024-01-01}}
--> 2 | false | -1 | NaN | -Infinity | -1.25 | -1E-10 |  | 0x | 9999-12-31 | 9999-12-31T00:00:00Z | 2024-01-01T00:00 | [] | {} | {null, null}
--> 3 | null | null | null | null | null | null | null | null | null | null | null | null | null | null
SELECT st.n.z, arr[0].y, m['k'][1] FROM t WHERE id = 1;
--> 2024-01-01 | a | 2
SELECT arr.x FROM t;
--> [1]
--> []
--> null
SELECT id FROM t WHERE isnan(f);
--> 2
SELECT id FROM t WHERE ts < TIMESTAMP '1970-01-01' AND dec > 1;
--> 1
SELECT id FROM t WHERE s = '' OR s IS NULL;
--> 2
--> 3
SELECT count(*), max(l), min(dt) FROM t;
--> 3 | 1 | 1969-12-31
DELETE FROM t WHERE id = 2;
UPDATE t SET s = 'three' WHERE id = 3;
SELECT id, s, _pos, _deleted, _spec_id FROM t;
--> 1 | one | 0 | false | 0
--> 2 |  | 1 | true | 0
--> 3 | null | 2 | true | 0
--> 3 | three | 0 | false | 0
ALTER TABLE t ADD COLUMN added INT;
ALTER TABLE t ALTER COLUMN f TYPE DOUBLE;
ALTER TABLE t ALTER COLUMN dec TYPE DECIMAL(12, 2);
SELECT id, f, dec, added FROM t;
--> 1 | 1.5 | 1.25 | null
--> 3 | null | null | null
SET `spark.sql.iceberg.vectorization.enabled` = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT id, f, dec, added, s, dt, ntz FROM t;
--> 1 | 1.5 | 1.25 | null | one | 1969-12-31 | 1500-01-01T00:00
--> 3 | null | null | null | three | null | null
SELECT count(*) FROM t WHERE length(input_file_name()) > 0;
--> 2
