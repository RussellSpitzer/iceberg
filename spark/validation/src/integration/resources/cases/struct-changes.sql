-- Reads and writes after changes to structs, names and types, from bugs reported by users
-- known issue: nothing can be written after the last field of a struct is dropped (#19305)
CREATE TABLE last_field (id INT, s STRUCT<a: INT, b: INT>) USING iceberg;
ALTER TABLE last_field DROP COLUMN s.a;
INSERT INTO last_field VALUES (1, NULL);
ALTER TABLE last_field DROP COLUMN s.b;
INSERT INTO last_field VALUES (2, NULL);
--> error InvalidSchemaException: Cannot write a schema with an empty group: optional group s = 2 {
SELECT id FROM last_field;
--> 1
-- an array of structs after its only field is dropped (#19138)
CREATE TABLE elements (id INT, items ARRAY<STRUCT<a: INT>>) USING iceberg;
INSERT INTO elements VALUES (1, array(named_struct('a', 10)));
ALTER TABLE elements DROP COLUMN items.element.a;
SELECT id, size(items) FROM elements;
--> 1 | 1
SELECT id, items FROM elements;
--> 1 | [{}]
-- known issue: a struct in an ORC file cannot be read after its only field is dropped (#19137)
CREATE TABLE only_field (id INT, s STRUCT<a: INT>) USING iceberg;
INSERT INTO only_field VALUES (1, named_struct('a', 10));
ALTER TABLE only_field DROP COLUMN s.a;
SELECT id, s FROM only_field;
--> 1 | {}
CREATE TABLE only_field_orc (id INT, s STRUCT<a: INT>) USING iceberg TBLPROPERTIES ('write.format.default' = 'orc');
INSERT INTO only_field_orc VALUES (1, named_struct('a', 10));
ALTER TABLE only_field_orc DROP COLUMN s.a;
SELECT id, s FROM only_field_orc;
--> error IllegalArgumentException: Missing ORC reader for field s (2)
-- known issue: a NULL struct is not NULL when only its partition field is read (#19189)
CREATE TABLE nested_partition (id INT, s STRUCT<a: INT, b: STRING>) USING iceberg PARTITIONED BY (s.a);
INSERT INTO nested_partition VALUES (1, named_struct('a', 1, 'b', 'x')), (2, NULL);
SELECT id, s.a, s IS NULL FROM nested_partition;
--> 1 | 1 | false
--> 2 | null | false
SELECT id, s, s IS NULL FROM nested_partition;
--> 1 | {1, x} | false
--> 2 | null | true
-- known issue: a nested identifier field cannot be renamed, or moves to another column (#19285)
CREATE TABLE keyed (s STRUCT<id: INT NOT NULL> NOT NULL, x INT NOT NULL) USING iceberg;
ALTER TABLE keyed SET IDENTIFIER FIELDS s.id;
ALTER TABLE keyed RENAME COLUMN s TO r;
--> error IllegalArgumentException: Cannot add field s.id as an identifier field: not found in current schema or added columns
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE keyed RENAME COLUMN s.id TO x;
SHOW TBLPROPERTIES keyed ('identifier-fields');
--> identifier-fields | [x]
-- a MERGE that does not touch a nullable struct with a required field (#16246)
CREATE TABLE required_field (id INT, v INT, s STRUCT<a: STRING NOT NULL, b: INT>) USING iceberg;
INSERT INTO required_field VALUES (1, 1, named_struct('a', 'x', 'b', 1)), (2, 2, NULL);
MERGE INTO required_field t USING (SELECT * FROM VALUES (1), (2) AS v(id)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 10;
SELECT * FROM required_field;
--> 1 | 10 | {x, 1}
--> 2 | 10 | null

-- time travel after a rename
-- known issue: filters use the current names of the columns, and Spark 4.2 also filters by the current partition columns (#16510, #19271)
CREATE TABLE renamed (x INT, p INT) USING iceberg PARTITIONED BY (p);
INSERT INTO renamed VALUES (1, 10), (2, 10), (3, 20);
ALTER TABLE renamed CREATE TAG t1;
ALTER TABLE renamed RENAME COLUMN x TO y;
SELECT * FROM renamed VERSION AS OF 't1';
--> 1 | 10
--> 2 | 10
--> 3 | 20
SELECT * FROM renamed VERSION AS OF 't1' WHERE x = 1;
--> error ValidationException: Cannot find field 'x' in struct: struct<1: y: optional int, 2: p: optional int>
ALTER TABLE renamed RENAME COLUMN p TO x;
INSERT INTO renamed VALUES (4, 30);
SELECT * FROM renamed VERSION AS OF 't1' WHERE x = 1;
--> 1 | 10
--> 2 | 10
SELECT * FROM renamed VERSION AS OF 't1' WHERE coalesce(x, 0) = 1;
--> 1 | 10
--> since 4.2: Spark lets the connector evaluate any filter on partition columns, and Iceberg takes the partition column from the current schema
EXPLAIN SELECT * FROM renamed VERSION AS OF 't1' WHERE coalesce(x, 0) = 1;
--> Filter < ColumnarToRow < BatchScan[]
--> since 4.2: Spark lets the connector evaluate any filter on partition columns, and Iceberg takes the partition column from the current schema
--> Project < Filter < BatchScan[]
-- known issue: REPLACE TABLE with another type reuses the field ID, so branches read wrong values (#19269)
CREATE TABLE retyped (id INT, v INT) USING iceberg;
INSERT INTO retyped VALUES (1, 100);
ALTER TABLE retyped CREATE BRANCH b;
ALTER TABLE retyped CREATE TAG g;
REPLACE TABLE retyped (id INT, v DATE) USING iceberg;
SELECT * FROM retyped VERSION AS OF 'g';
--> 1 | 100
SELECT * FROM retyped VERSION AS OF 'b';
--> 1 | 1970-04-11
-- a SELECT * view after a column is added in front of the others (#19272)
CREATE TABLE base (a INT, b INT) USING iceberg;
INSERT INTO base VALUES (1, 10);
CREATE VIEW star AS SELECT * FROM base;
ALTER TABLE base ADD COLUMN z INT FIRST;
SELECT * FROM star;
--> error AnalysisException: Cannot read view star: expected query column `a` at position 0 but found `z`. Re-create the view by running CREATE OR REPLACE VIEW
--> since 4.0: Iceberg throws its own subclass of AnalysisException
--> error IcebergAnalysisException: Cannot read view star: expected query column `a` at position 0 but found `z`. Re-create the view by running CREATE OR REPLACE VIEW
--> since 4.2: Spark supports v2 views itself, and finds the columns of a view by name
--> 1 | 10
-- known issue: a void column cannot be changed to another type (#18305)
CREATE TABLE unknown (id INT, payload VOID) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO unknown (id) VALUES (1);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
ALTER TABLE unknown ALTER COLUMN payload TYPE STRING;
--> error IllegalArgumentException: Cannot change column type: payload: unknown -> string
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
SELECT * FROM unknown;
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
--> 1 | null
-- known issue: a sort column that is missing in the data fails a write that accepts any schema (#10751)
CREATE TABLE sorted (id INT, ts INT) USING iceberg TBLPROPERTIES ('write.spark.accept-any-schema' = 'true');
ALTER TABLE sorted WRITE ORDERED BY ts;
JAVA append validation.db.sorted OPTIONS (mergeSchema=true) AS SELECT 1 AS id;
--> error AnalysisException: Unable to resolve ts given [id].
SELECT * FROM sorted;
-- filters on a column with a default that old files do not have (#16690)
CREATE TABLE defaults (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO defaults VALUES (1);
JAVA addColumn validation.db.defaults OPTIONS (name=c, type=int, default=5);
JAVA addColumn validation.db.defaults OPTIONS (name=s, type=string, default=x);
REFRESH TABLE defaults;
INSERT INTO defaults VALUES (2, 6, 'y');
SELECT * FROM defaults;
--> 1 | 5 | x
--> 2 | 6 | y
SELECT id FROM defaults WHERE c = 5;
--> 1
SELECT id FROM defaults WHERE c IS NULL;
SELECT id FROM defaults WHERE s = 'x';
--> 1
SELECT min(c), max(c), count(c) FROM defaults;
--> 5 | 6 | 2
DELETE FROM defaults WHERE c = 5;
SELECT id FROM defaults;
--> 2
-- known issue: a Spark default of an imported table is lost for its old files (#19273)
CREATE TABLE spark_catalog.default.with_default (id INT) USING parquet;
INSERT INTO spark_catalog.default.with_default VALUES (1);
ALTER TABLE spark_catalog.default.with_default ADD COLUMN c INT DEFAULT 7;
SELECT * FROM spark_catalog.default.with_default;
--> 1 | 7
CALL spark_catalog.system.snapshot('spark_catalog.default.with_default', 'spark_catalog.default.with_default_copy');
--> 1
SELECT * FROM spark_catalog.default.with_default_copy;
--> 1 | null
DROP TABLE spark_catalog.default.with_default_copy;
DROP TABLE spark_catalog.default.with_default;
