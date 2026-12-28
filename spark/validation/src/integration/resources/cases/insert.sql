-- How INSERT resolves columns and converts values
CREATE TABLE t (id INT, data STRING, amount DECIMAL(5, 2)) USING iceberg;
INSERT INTO t VALUES (1, 'a', 1.5);
INSERT INTO t (data, id, amount) VALUES ('b', 2, 2.5);
INSERT INTO t (id) VALUES (3);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
INSERT INTO t BY NAME SELECT 'd' AS data, 4 AS id, 4.5 AS amount;
INSERT INTO t BY NAME SELECT 5 AS id;
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
SELECT * FROM t;
--> 1 | a | 1.50
--> 2 | b | 2.50
--> 4 | d | 4.50
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
--> 1 | a | 1.50
--> 2 | b | 2.50
--> 3 | null | null
--> 4 | d | 4.50
--> 5 | null | null
INSERT INTO t VALUES (1, 'a');
--> error INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS
INSERT INTO t VALUES (1, 'a', 1.0, 'extra');
--> error INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS
INSERT INTO t VALUES ('not a number', 'a', 1.0);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST
INSERT INTO t VALUES (3000000000, 'a', 1.0);
--> error CAST_OVERFLOW_IN_TABLE_INSERT
INSERT INTO t VALUES (6, 'a', 12345.67);
--> error CAST_OVERFLOW_IN_TABLE_INSERT
INSERT INTO t VALUES (7, 'a', 1.239);
INSERT INTO t SELECT CAST(8 AS BIGINT), 8, 8;
SELECT * FROM t WHERE id > 5;
--> 7 | a | 1.24
--> 8 | 8 | 8.00
CREATE TABLE required (id INT NOT NULL, data STRING) USING iceberg;
INSERT INTO required VALUES (NULL, 'a');
--> error INTERNAL_ERROR
--> since 4.0: Spark reports null violations with their own error condition
--> error NOT_NULL_ASSERT_VIOLATION
INSERT INTO required (data) VALUES ('a');
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
SELECT count(*) FROM required;
--> 0

-- struct fields given in a different order than the table has them
CREATE TABLE nested (id INT, s STRUCT<a: STRING, b: STRING>, arr ARRAY<STRUCT<a: STRING, b: STRING>>) USING iceberg;
INSERT INTO nested SELECT 1, named_struct('b', '1', 'a', '2'), array(named_struct('b', '1', 'a', '2'));
INSERT INTO nested (id, s, arr) SELECT 2, named_struct('b', '1', 'a', '2'), array(named_struct('b', '1', 'a', '2'));
INSERT INTO nested BY NAME SELECT 3 AS id, named_struct('b', '1', 'a', '2') AS s, array(named_struct('b', '1', 'a', '2')) AS arr;
SELECT id, s.a, s.b, arr[0].a, arr[0].b FROM nested;
--> 1 | 1 | 2 | 1 | 2
--> 2 | 1 | 2 | 2 | 1
--> 3 | 2 | 1 | 2 | 1

CREATE TABLE parted (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO parted VALUES (1, 'a'), (2, 'b');
SET spark.sql.sources.partitionOverwriteMode = dynamic;
--> spark.sql.sources.partitionOverwriteMode | dynamic
INSERT OVERWRITE parted VALUES (3, 'a');
SELECT * FROM parted;
--> 2 | b
--> 3 | a
INSERT OVERWRITE parted PARTITION (p = 'b') SELECT 4;
SELECT * FROM parted;
--> 3 | a
--> 4 | b
SET spark.sql.sources.partitionOverwriteMode = static;
--> spark.sql.sources.partitionOverwriteMode | static
INSERT OVERWRITE parted VALUES (5, 'c');
SELECT * FROM parted;
--> 5 | c
INSERT INTO parted REPLACE WHERE p = 'c' SELECT 6, 'c';
SELECT * FROM parted;
--> 6 | c
TRUNCATE TABLE parted;
SELECT count(*) FROM parted;
--> 0
