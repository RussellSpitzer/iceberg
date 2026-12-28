-- CREATE, REPLACE, RENAME and DROP
CREATE TABLE IF NOT EXISTS t (id INT NOT NULL, data STRING) USING iceberg COMMENT 'a table' TBLPROPERTIES ('p1' = 'a', 'write.format.default' = 'orc');
CREATE TABLE IF NOT EXISTS t (other INT) USING iceberg;
SHOW TBLPROPERTIES t ('p1');
--> p1 | a
SHOW TBLPROPERTIES t ('comment');
--> comment | Table validation.db.t does not have property: comment
SHOW TBLPROPERTIES t ('format');
--> format | iceberg/orc
SHOW TBLPROPERTIES t ('format-version');
--> format-version | 2
SHOW CREATE TABLE t;
--> CREATE TABLE validation.db.t (
--> id INT NOT NULL,
--> data STRING)
--> USING iceberg
--> COMMENT 'a table'
--> LOCATION '/db/t'
--> TBLPROPERTIES (
--> 'current-snapshot-id' = 'none',
--> 'format' = 'iceberg/orc',
--> 'format-version' = '2',
--> 'p1' = 'a',
--> 'write.format.default' = 'orc',
--> 'write.parquet.compression-codec' = 'zstd')
--> since 4.2: Spark writes the collation of every string column
--> CREATE TABLE validation.db.t (
--> id INT NOT NULL,
--> data STRING COLLATE UTF8_BINARY)
--> USING iceberg
--> COMMENT 'a table'
--> LOCATION '/db/t'
--> TBLPROPERTIES (
--> 'current-snapshot-id' = 'none',
--> 'format' = 'iceberg/orc',
--> 'format-version' = '2',
--> 'p1' = 'a',
--> 'write.format.default' = 'orc',
--> 'write.parquet.compression-codec' = 'zstd')
CREATE TABLE as_parquet (id INT) USING parquet;
CREATE TABLE no_provider (id INT);
SHOW TBLPROPERTIES no_provider ('provider');
--> provider | Table validation.db.no_provider does not have property: provider
CREATE TABLE located (id INT) USING iceberg LOCATION 'memory://custom/located';
INSERT INTO located VALUES (1);
SELECT file_path LIKE 'memory://custom/located/data/%' FROM db.located.files;
--> true
ALTER TABLE t SET TBLPROPERTIES ('p1' = 'b', 'p2' = 'c');
ALTER TABLE t UNSET TBLPROPERTIES ('p1');
SHOW TBLPROPERTIES t ('p1');
--> p1 | Table validation.db.t does not have property: p1
SHOW TBLPROPERTIES t ('p2');
--> p2 | c
ALTER TABLE t SET TBLPROPERTIES ('format-version' = '3');
SHOW TBLPROPERTIES t ('format-version');
--> format-version | 3
ALTER TABLE t SET TBLPROPERTIES ('format-version' = '1');
--> error IllegalArgumentException: Cannot downgrade v3 table to v1
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t SET LOCATION 'memory://custom/moved';
ALTER TABLE t RENAME TO renamed;
SHOW TABLES;
--> db | as_parquet | false
--> db | located | false
--> db | no_provider | false
--> db | renamed | false
SELECT * FROM t;
--> error TABLE_OR_VIEW_NOT_FOUND
CREATE TABLE ctas USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('k' = 'v') AS SELECT id, id % 2 AS part FROM range(4);
SELECT partition, record_count FROM db.ctas.partitions;
--> {0} | 2
--> {1} | 2
REPLACE TABLE ctas USING iceberg AS SELECT id FROM range(2);
SELECT * FROM ctas;
--> 0
--> 1
SHOW TBLPROPERTIES ctas ('k');
--> k | v
SELECT count(*) FROM db.ctas.snapshots;
--> 2
REPLACE TABLE missing USING iceberg AS SELECT 1 AS id;
--> error TABLE_OR_VIEW_NOT_FOUND
CREATE OR REPLACE TABLE ctas (x STRING) USING iceberg PARTITIONED BY (x);
DESCRIBE ctas;
--> # Partition Information |  |
--> # col_name | data_type | comment
--> x | string | null
--> x | string | null
CREATE TABLE transforms (id INT, ts TIMESTAMP, d DATE, n TIMESTAMP_NTZ, s STRING) USING iceberg
PARTITIONED BY (year(d), hour(ts), day(n), BUCKET(3, id), truncate(s, 2));
DESCRIBE transforms;
--> |  |
--> # Partitioning |  |
--> Part 0 | years(d) |
--> Part 1 | hours(ts) |
--> Part 2 | days(n) |
--> Part 3 | bucket(3, id) |
--> Part 4 | truncate(2, s) |
--> d | date | null
--> id | int | null
--> n | timestamp_ntz | null
--> s | string | null
--> ts | timestamp | null
CREATE TABLE bad (id INT) USING iceberg PARTITIONED BY (nope);
--> error AnalysisException: Couldn't find column nope in:
CREATE TABLE bad (id INT) USING iceberg PARTITIONED BY (unknown(id));
--> error UnsupportedOperationException: Transform is not supported: unknown(id)
CREATE TABLE like_t LIKE renamed;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.2: Spark added CREATE TABLE LIKE for v2 catalogs, and the Iceberg 4.2 module implements it
DROP TABLE renamed PURGE;
DROP TABLE renamed;
--> error TABLE_OR_VIEW_NOT_FOUND
DROP TABLE IF EXISTS renamed;
ALTER TABLE as_parquet SET TBLPROPERTIES ('gc.enabled' = 'false');
DROP TABLE as_parquet PURGE;
--> error ValidationException: Cannot purge table: GC is disabled (deleting files may corrupt other tables)
SHOW TABLES;
--> db | as_parquet | false
--> db | ctas | false
--> db | located | false
--> db | no_provider | false
--> db | transforms | false
--> since 4.2: Spark added CREATE TABLE LIKE for v2 catalogs, and the Iceberg 4.2 module implements it
--> db | as_parquet | false
--> db | ctas | false
--> db | like_t | false
--> db | located | false
--> db | no_provider | false
--> db | transforms | false
