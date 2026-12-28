-- Table creation, type mapping and partition transforms
CREATE TABLE types (
  b BOOLEAN, i INT NOT NULL COMMENT 'an int', l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(9, 2), s STRING,
  bin BINARY, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, arr ARRAY<INT>, m MAP<STRING, INT>, st STRUCT<x: INT, y: STRING>)
USING iceberg;
DESCRIBE types;
--> arr | array<int> | null
--> b | boolean | null
--> bin | binary | null
--> d | double | null
--> dec | decimal(9,2) | null
--> dt | date | null
--> f | float | null
--> i | int | an int
--> l | bigint | null
--> m | map<string,int> | null
--> ntz | timestamp_ntz | null
--> s | string | null
--> st | struct<x:int,y:string> | null
--> ts | timestamp | null
INSERT INTO types VALUES (
  true, 1, 2L, 1.5F, 2.5D, 3.25, 's', X'CAFE', DATE '2024-02-29', TIMESTAMP '2024-02-29 01:02:03.123456',
  TIMESTAMP_NTZ '2024-02-29 01:02:03.123456', array(1, NULL), map('k', 1), named_struct('x', 1, 'y', NULL));
SELECT * FROM types;
--> true | 1 | 2 | 1.5 | 2.5 | 3.25 | s | 0xcafe | 2024-02-29 | 2024-02-29T01:02:03.123456Z | 2024-02-29T01:02:03.123456 | [1, null] | {k=1} | {1, null}
INSERT INTO types (i) VALUES (2);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
SELECT * FROM types WHERE i = 2;
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
--> null | 2 | null | null | null | null | null | null | null | null | null | null | null | null
CREATE TABLE types_ctas USING iceberg AS SELECT ts, ntz, dec, arr FROM types WHERE i = 1;
DESCRIBE types_ctas;
--> arr | array<int> | null
--> dec | decimal(9,2) | null
--> ntz | timestamp_ntz | null
--> ts | timestamp | null
CREATE TABLE like_table LIKE types;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark added CREATE TABLE LIKE for v2 catalogs, and the Iceberg 4.2 module implements it
CREATE TABLE types (i INT) USING iceberg;
--> error TABLE_OR_VIEW_ALREADY_EXISTS
CREATE TABLE parts (id BIGINT, name STRING, ts TIMESTAMP, d DATE) USING iceberg
PARTITIONED BY (bucket(4, id), truncate(2, name), days(ts), months(d));
INSERT INTO parts VALUES (1, 'abc', TIMESTAMP '2024-01-01 10:00:00', DATE '2024-03-04'), (2, 'xyz', NULL, NULL);
SELECT partition, record_count FROM db.parts.partitions;
--> {0, ab, 2024-01-01, 650} | 1
--> {0, xy, null, null} | 1
-- char and varchar lengths are not kept by Iceberg
CREATE TABLE chars (c CHAR(3), v VARCHAR(3)) USING iceberg;
INSERT INTO chars VALUES ('a', 'b');
SELECT c, length(c), v FROM chars;
--> a | 1 | b
INSERT INTO chars VALUES ('abcd', 'abcd');
CREATE TABLE variants (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO variants SELECT 1, parse_json('{"a": 1, "b": [true, null]}');
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
SELECT id, to_json(v), variant_get(v, '$.a', 'int') FROM variants;
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
--> 1 | {"a":1,"b":[true,null]} | 1
CREATE TABLE defaults (id INT, data STRING DEFAULT 'x') USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_FEATURE.TABLE_OPERATION
--> since 4.2: The Iceberg 4.2 module supports column defaults
DROP TABLE types;
SELECT * FROM types;
--> error TABLE_OR_VIEW_NOT_FOUND
