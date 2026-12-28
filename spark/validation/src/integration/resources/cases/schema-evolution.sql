-- ALTER TABLE and schema changes made by writes
CREATE TABLE t (id INT COMMENT 'old', data STRING, s STRUCT<a: INT>) USING iceberg;
INSERT INTO t VALUES (1, 'a', named_struct('a', 1));
ALTER TABLE t ADD COLUMNS (extra INT COMMENT 'new' AFTER id, s.b STRING);
ALTER TABLE t ALTER COLUMN id TYPE BIGINT;
ALTER TABLE t ALTER COLUMN id COMMENT 'changed';
ALTER TABLE t RENAME COLUMN data TO name;
DESCRIBE t;
--> extra | int | new
--> id | bigint | changed
--> name | string | null
--> s | struct<a:int,b:string> | null
SELECT * FROM t;
--> 1 | null | a | {1, null}
ALTER TABLE t ALTER COLUMN name TYPE INT;
--> error NOT_SUPPORTED_CHANGE_COLUMN
ALTER TABLE t ADD COLUMN req INT NOT NULL;
--> error IllegalArgumentException: Incompatible change: cannot add required column: req
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP COLUMN missing;
--> error AnalysisException: Missing field missing in table validation.db.t with schema:
--> since 4.0: Spark resolves the dropped column and suggests similar names
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
ALTER TABLE t DROP COLUMN extra;
ALTER TABLE t ADD PARTITION FIELD bucket(2, id);
ALTER TABLE t WRITE ORDERED BY id;
INSERT INTO t VALUES (2, 'b', named_struct('a', 2, 'b', 'x'));
SELECT * FROM t;
--> 1 | a | {1, null}
--> 2 | b | {2, x}
COMMENT ON COLUMN t.id IS NULL;
--> error PARSE_SYNTAX_ERROR
DESCRIBE t;
--> |  |
--> # Partitioning |  |
--> Part 0 | bucket(2, id) |
--> id | bigint | changed
--> name | string | null
--> s | struct<a:int,b:string> | null

CREATE TABLE evolving (id INT, data STRING) USING iceberg;
INSERT INTO evolving SELECT 1 AS id, 'a' AS data;
MERGE WITH SCHEMA EVOLUTION INTO evolving t USING (SELECT 2 AS id, 'b' AS data, 9 AS added) s ON t.id = s.id
WHEN NOT MATCHED THEN INSERT *;
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark parses MERGE WITH SCHEMA EVOLUTION, but Iceberg ignores it before 4.1
INSERT WITH SCHEMA EVOLUTION INTO evolving SELECT 3 AS id, 'c' AS data, 7 AS more;
--> error PARSE_SYNTAX_ERROR
--> since 4.2: Spark added INSERT WITH SCHEMA EVOLUTION
SELECT * FROM evolving;
--> 1 | a
--> since 4.0: Spark parses MERGE WITH SCHEMA EVOLUTION, but Iceberg ignores it before 4.1 and drops the new column
--> 1 | a
--> 2 | b
--> since 4.1: The Iceberg 4.1 module supports MERGE WITH SCHEMA EVOLUTION
--> 1 | a | null
--> 2 | b | 9
--> since 4.2: Spark added INSERT WITH SCHEMA EVOLUTION
--> 1 | a | null
--> 2 | b | 9
--> 3 | c | 7
