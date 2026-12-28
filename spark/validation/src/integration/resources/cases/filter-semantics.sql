-- Filters that must give the same rows whether Iceberg or Spark evaluates them, from bugs reported by users
-- NULL partitions
-- known issue: <> inside OR or NOT returns the NULL partition (#19110)
CREATE TABLE regions (id INT, region STRING) USING iceberg PARTITIONED BY (region);
INSERT INTO regions VALUES (1, 'eu'), (2, 'us'), (3, NULL), (4, 'apac');
SELECT id FROM regions WHERE region <> 'eu';
--> 2
--> 4
SELECT id FROM regions WHERE region <> 'eu' OR region <> 'us';
--> 1
--> 2
--> 3
--> 4
SELECT id FROM regions WHERE region = 'eu' OR region <> 'us';
--> 1
--> 3
--> 4
SELECT count(*) FROM regions WHERE region = 'eu' OR region <> 'us';
--> 3
SELECT id FROM regions WHERE NOT (region = 'eu' AND region IS NULL);
--> 1
--> 2
--> 3
--> 4
SELECT id FROM regions WHERE region NOT IN ('eu', 'us');
--> 4
SELECT id FROM regions WHERE region NOT LIKE 'e%';
--> 2
--> 4
SELECT id FROM regions WHERE region IS DISTINCT FROM 'eu';
--> 2
--> 3
--> 4
SELECT id FROM regions WHERE NOT (region <=> 'eu');
--> 2
--> 3
--> 4
EXPLAIN SELECT id FROM regions WHERE region = 'eu' OR region <> 'us';
--> Project < ColumnarToRow < BatchScan[(region = 'eu' OR NOT (region = 'us'))]
-- known issue: a prefix filter that is not alone fails for the NULL partition (#18412)
SELECT id FROM regions WHERE region NOT LIKE 'e%' OR region = 'eu';
--> error NullPointerException: null
-- the same filters on a column that is not a partition
CREATE TABLE plain (id INT, region STRING) USING iceberg;
INSERT INTO plain SELECT * FROM regions;
SELECT id FROM plain WHERE region = 'eu' OR region <> 'us';
--> 1
--> 4
SELECT id FROM plain WHERE NOT (region = 'eu' AND region IS NULL);
--> 1
--> 2
--> 4
SELECT id FROM plain WHERE region NOT LIKE 'e%' OR region = 'eu';
--> 1
--> 2
--> 4
-- known issue: a metadata delete with < removes the NULL partition when it shares a manifest (#18672, #19434)
CREATE TABLE less (id INT, d DATE) USING iceberg PARTITIONED BY (d);
INSERT INTO less VALUES (1, DATE '2026-10-01'), (2, NULL), (3, DATE '2026-10-20');
DELETE FROM less WHERE d < DATE '2026-10-10';
SELECT * FROM less;
--> 3 | 2026-10-20
-- known issue: a metadata delete with <>, NOT IN or NOT LIKE removes rows with NULL (#18605)
CREATE TABLE not_equal (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO not_equal VALUES (1, 'a1'), (2, NULL), (3, 'b1');
DELETE FROM not_equal WHERE data <> 'a1';
SELECT * FROM not_equal;
--> 1 | a1
CREATE TABLE not_in (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO not_in VALUES (1, 'a1'), (2, NULL), (3, 'b1');
DELETE FROM not_in WHERE data NOT IN ('a1');
SELECT * FROM not_in;
--> 1 | a1
CREATE TABLE not_like (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO not_like VALUES (1, 'a1'), (2, NULL), (3, 'b1');
DELETE FROM not_like WHERE data NOT LIKE 'a%';
--> error NullPointerException: Cannot invoke "String.startsWith(String)" because the return value of "org.apache.iceberg.expressions.BoundReference.eval(org.apache.iceberg.StructLike)" is null
--> since 4.0: Spark reports an unexpected exception as INTERNAL_ERROR
--> error INTERNAL_ERROR
SELECT * FROM not_like;
--> 1 | a1
--> 2 | null
--> 3 | b1
CREATE TABLE not_equal_update (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO not_equal_update VALUES (1, 'a1'), (2, NULL), (3, 'b1');
UPDATE not_equal_update SET id = id * 10 WHERE data <> 'a1';
SELECT * FROM not_equal_update;
--> 1 | a1
--> 2 | null
--> 30 | b1

-- NaN and signed zero
-- known issue: > skips files that only have NaN, which Spark sorts above every number (#19264)
CREATE TABLE nan (id INT, x DOUBLE) USING iceberg;
INSERT INTO nan VALUES (1, CAST('NaN' AS DOUBLE));
INSERT INTO nan VALUES (2, 1.5D);
INSERT INTO nan SELECT /*+ COALESCE(1) */ * FROM VALUES (3, CAST('NaN' AS DOUBLE)), (4, 0.5D), (5, NULL) AS v(id, x);
SELECT id FROM nan WHERE x >= 1D;
--> 2
SELECT id FROM nan WHERE x > 100D;
SELECT id FROM nan WHERE x + 0 > 100D;
--> 1
--> 3
SELECT id FROM nan WHERE x = CAST('NaN' AS DOUBLE);
--> 1
--> 3
SELECT id FROM nan WHERE x <> 1.5D;
--> 1
--> 3
--> 4
-- MIN and MAX with NaN, from metadata and from the rows (#15069)
SELECT min(x), max(x), count(x) FROM nan;
--> 0.5 | NaN | 4
SET `spark.sql.iceberg.aggregate-push-down.enabled` = false;
--> spark.sql.iceberg.aggregate-push-down.enabled | false
SELECT min(x), max(x), count(x) FROM nan;
--> 0.5 | NaN | 4
RESET `spark.sql.iceberg.aggregate-push-down.enabled`;
DELETE FROM nan WHERE x > 100D;
SELECT * FROM nan;
--> 1 | NaN
--> 2 | 1.5
--> 3 | NaN
--> 4 | 0.5
--> 5 | null
-- known issue: Iceberg orders -0.0 before 0.0 and Spark treats them as equal (#18723)
CREATE TABLE zero (id INT, x DOUBLE) USING iceberg;
INSERT INTO zero VALUES (1, -0.0D);
INSERT INTO zero VALUES (2, 0.0D);
SELECT id FROM zero WHERE x = 0.0D;
--> 2
SELECT id FROM zero WHERE x >= 0.0D;
--> 2
SELECT id FROM zero WHERE x < 0.0D;

-- ORC
-- known issue: IS DISTINCT FROM and IS NULL on a struct field skip rows in ORC files (#19191, #19064)
CREATE TABLE orc (id INT, a INT, s STRUCT<b: INT>) USING iceberg TBLPROPERTIES ('write.format.default' = 'orc');
INSERT INTO orc VALUES (1, 3, named_struct('b', 1)), (2, 7, named_struct('b', NULL));
INSERT INTO orc VALUES (3, NULL, NULL);
SELECT id FROM orc WHERE a IS DISTINCT FROM 7;
--> 1
SELECT id FROM orc WHERE coalesce(a, a) IS DISTINCT FROM 7;
--> 1
--> 3
SELECT id FROM orc WHERE s.b IS NULL;
--> 2
SELECT id FROM orc WHERE coalesce(s.b, s.b) IS NULL;
--> 2
--> 3

-- types and transforms
-- a metadata delete keeps the bounds of binary partitions (#15128)
CREATE TABLE bin (id BIGINT, data BINARY) USING iceberg PARTITIONED BY (data);
INSERT INTO bin VALUES (1, X'e3bcd1'), (2, X'bcd1');
DELETE FROM bin WHERE data = X'bcd1';
SELECT id, hex(data) FROM bin WHERE data = X'e3bcd1';
--> 1 | E3BCD1
-- known issue: a transform function on an identity partition fails (#15502)
CREATE TABLE ts (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (ts);
INSERT INTO ts VALUES (1, TIMESTAMP '2026-01-06 18:00:00'), (2, TIMESTAMP '2026-01-07 18:00:00');
SELECT id FROM ts WHERE system.hours(ts) = 490674;
--> error ValidationException: Invalid value for conversion to type timestamptz: 490674 (java.lang.Integer)
SELECT id FROM ts WHERE system.days(ts) = DATE '2026-01-06';
--> error ValidationException: Invalid value for conversion to type timestamptz: 20459 (java.lang.Integer)
SELECT id FROM ts WHERE to_date(ts) = DATE '2026-01-06';
--> 1
EXPLAIN DELETE FROM ts WHERE to_date(ts) = DATE '2026-01-06';
--> DeleteFromTable
DELETE FROM ts WHERE to_date(ts) = DATE '2026-01-06';
SELECT id FROM ts;
--> 2
-- known issue: truncating a value near the smallest integer overflows, so its file is skipped (#19023, #18111)
CREATE TABLE smallest (id INT) USING iceberg PARTITIONED BY (truncate(10, id));
INSERT INTO smallest VALUES (-2147483648), (5);
SELECT id FROM smallest WHERE id < 0;
SELECT id FROM smallest WHERE id = -2147483648;
--> -2147483648
-- an escaped underscore is not pushed as a prefix (#14995)
CREATE TABLE paths (id INT, path STRING) USING iceberg;
INSERT INTO paths VALUES (1, 'a_b/x'), (2, 'acb/x');
SELECT id FROM paths WHERE path LIKE 'a\\_b/%';
--> 1
SELECT id FROM paths WHERE path LIKE 'a|_b/%' ESCAPE '|';
--> 1
EXPLAIN SELECT id FROM paths WHERE path LIKE 'a|_b/%' ESCAPE '|';
--> Project < Filter < ColumnarToRow < BatchScan[path IS NOT NULL]
EXPLAIN SELECT id FROM paths WHERE startswith(path, 'a_b/');
--> Project < Filter < ColumnarToRow < BatchScan[path IS NOT NULL, path LIKE 'a_b/%']

-- column names in another case
-- known issue: overwrites by filter are always case sensitive (#12702)
INSERT INTO regions REPLACE WHERE REGION = 'us' VALUES (22, 'us');
--> error ValidationException: Cannot find field 'REGION' in struct: struct<1: id: optional int, 2: region: optional string>
SELECT * FROM regions WHERE REGION = 'us';
--> 2 | us
DELETE FROM regions WHERE REGION = 'us';
JAVA overwrite validation.db.regions ON REGION = 'eu' AS SELECT 11 AS id, 'eu' AS region;
--> error ValidationException: Cannot find field 'REGION' in struct: struct<1: id: optional int, 2: region: optional string>
SELECT * FROM regions;
--> 1 | eu
--> 3 | null
--> 4 | apac

-- metadata tables
-- negated filters on all_manifests (#17345)
CREATE TABLE manifests (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO manifests SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2) AS v(id);
DELETE FROM manifests WHERE id = 1;
SELECT content, count(*) FROM db.manifests.all_manifests WHERE content = 0 GROUP BY content;
--> 0 | 2
SELECT content, count(*) FROM db.manifests.all_manifests WHERE content != 0 GROUP BY content;
--> 1 | 1
SELECT content, count(*) FROM db.manifests.all_manifests WHERE NOT (content = 0) GROUP BY content;
--> 1 | 1
SELECT content, count(*) FROM db.manifests.all_manifests WHERE content + 0 != 0 GROUP BY content;
--> 1 | 1
