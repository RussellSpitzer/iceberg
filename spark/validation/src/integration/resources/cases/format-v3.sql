-- Format version 3: deletion vectors, row lineage, defaults and new types
CREATE TABLE t (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
INSERT INTO t SELECT /*+ COALESCE(1) */ CAST(id AS INT), 'x' FROM range(5);
DELETE FROM t WHERE id = 1;
DELETE FROM t WHERE id = 2;
SELECT content, file_format, record_count FROM db.t.files;
--> 0 | PARQUET | 5
--> 1 | PUFFIN | 2
UPDATE t SET data = 'y' WHERE id = 3;
MERGE INTO t USING (SELECT 4 AS id UNION ALL SELECT 9) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = 'm' WHEN NOT MATCHED THEN INSERT (id, data) VALUES (s.id, 'new');
SELECT id, data, _row_id, _last_updated_sequence_number FROM t;
--> 0 | x | 0 | 1
--> 3 | y | 3 | 4
--> 4 | m | 4 | 5
--> 9 | new | 7 | 5
CALL system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'));
--> 3 | 1 | <bytes> | 0 | 1
SELECT id, _row_id FROM t;
--> 0 | 0
--> 3 | 3
--> 4 | 4
--> 9 | 7
CREATE TABLE variants (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.parquet.shred-variants' = 'true');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO variants SELECT id, parse_json(concat('{"a": ', id, ', "s": "x"}')) FROM VALUES (1), (2) AS r(id);
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
SELECT id, variant_get(v, '$.a', 'int') AS a FROM variants WHERE variant_get(v, '$.a', 'int') > 1;
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
--> 2 | 2
CREATE TABLE geo (id INT, g GEOMETRY(4326)) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
INSERT INTO geo VALUES (1, st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 4326));
--> error UNRESOLVED_ROUTINE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
SELECT id, hex(st_asbinary(g)) FROM geo;
--> error UNRESOLVED_ROUTINE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
--> 1 | 0101000000000000000000F03F0000000000000040
CREATE TABLE void_col (id INT, v VOID) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO void_col VALUES (1, NULL);
SELECT * FROM void_col;
--> 1 | null
CREATE TABLE nanos (ts TIMESTAMP_NTZ(9)) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
ALTER TABLE t ADD COLUMN dflt INT DEFAULT 5;
--> error UnsupportedOperationException: Cannot add column dflt since setting default values in Spark is currently unsupported
INSERT INTO t (id, data) VALUES (20, 'dflt');
SELECT * FROM t WHERE id = 20;
--> 20 | dflt
INSERT INTO t VALUES (21, 'dflt', DEFAULT);
--> error UNRESOLVED_COLUMN.WITHOUT_SUGGESTION
CREATE TABLE nested_geo (id INT, a ARRAY<GEOMETRY(4326)>, m MAP<STRING, GEOGRAPHY(4326)>, s STRUCT<g: GEOMETRY(4326)>) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
INSERT INTO nested_geo SELECT 1, array(g, NULL), map('a', st_geogfromwkb(st_asbinary(g))), struct(g) FROM geo;
--> error UNRESOLVED_ROUTINE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
INSERT INTO nested_geo VALUES (2, NULL, NULL, NULL);
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
SELECT id, hex(st_asbinary(a[0])), a[1] IS NULL, hex(st_asbinary(m['a'])), hex(st_asbinary(s.g)) FROM nested_geo;
--> error UNRESOLVED_ROUTINE
--> since 4.1: Spark added GEOMETRY, disabled by default
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark enabled GEOMETRY and GEOGRAPHY by default
--> 1 | 0101000000000000000000F03F0000000000000040 | true | 0101000000000000000000F03F0000000000000040 | 0101000000000000000000F03F0000000000000040
--> 2 | null | true | null | null
CREATE TABLE nested_variant (id INT, a ARRAY<VARIANT>, m MAP<STRING, VARIANT>, s STRUCT<v: VARIANT>) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO nested_variant SELECT 1, array(parse_json('1'), NULL), map('a', parse_json('{"b": 2}')), struct(parse_json('"c"'));
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
SELECT * FROM nested_variant;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> 1 | [1, null] | {a={"b":2}} | {"c"}
