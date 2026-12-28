-- Iceberg functions and Spark semantics that decide what gets written
SELECT validation.system.bucket(16, 'iceberg'), validation.system.truncate(3, 'iceberg'), validation.system.truncate(10, 17);
--> 9 | ice | 10
SELECT validation.system.years(DATE '2024-05-06'), validation.system.months(DATE '2024-05-06'), validation.system.days(DATE '2024-05-06'), validation.system.hours(TIMESTAMP '1970-01-02 01:00:00');
--> 54 | 652 | 2024-05-06 | 25
SELECT validation.system.bucket(4, 1.5F);
--> error UnsupportedOperationException: Expected column to be date, tinyint, smallint, int, bigint, decimal, timestamp, string, or binary
SELECT validation.system.missing(1);
--> error UNRESOLVED_ROUTINE
SELECT CAST('abc' AS INT);
--> null
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
SELECT 1 / 0;
--> null
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error DIVIDE_BY_ZERO
SELECT 2147483647 + 1;
--> -2147483648
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error ARITHMETIC_OVERFLOW
CREATE TABLE t (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO t VALUES (1, 'hr'), (2, '1');
SELECT id FROM t WHERE CAST(p AS INT) = 1;
--> 2
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
DELETE FROM t WHERE CAST(p AS INT) = 1;
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
SELECT * FROM t;
--> 1 | hr
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> 1 | hr
--> 2 | 1
SELECT id FROM t WHERE id = '1';
--> 1
SELECT id FROM t WHERE id = 'x';
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
SELECT id FROM t WHERE p = 1;
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
