-- Names, properties and catalogs that are easy to get wrong, from bugs reported by users
-- names of columns
-- known issue: a dot in a name next to a struct with the same path (#13807)
CREATE TABLE dots USING iceberg AS SELECT 1 AS `A.B`, named_struct('C', 2) AS `A`;
SELECT * FROM dots;
--> 1 | {2}
CREATE TABLE same_path USING iceberg AS SELECT 1 AS `A.B`, named_struct('B', 2) AS `A`;
--> error ValidationException: Invalid schema: multiple fields for name A.B: 0 and 2
-- metrics settings for a name with a dot (#10115, #11950)
CREATE TABLE dot_metrics (`event.string` STRING, `log.string` STRING) USING iceberg PARTITIONED BY (truncate(2, `event.string`)) TBLPROPERTIES ('write.metadata.metrics.column.event.string' = 'full', 'write.metadata.metrics.default' = 'none');
INSERT INTO dot_metrics VALUES ('abcdef', 'x');
SELECT size(lower_bounds) FROM db.dot_metrics.files;
--> 1
SELECT * FROM dot_metrics WHERE `event.string` = 'abcdef';
--> abcdef | x
-- special characters in partition columns and their values (#10279)
CREATE TABLE files.db.special (`n#r` STRING, `a b` STRING, id INT) USING iceberg PARTITIONED BY (`n#r`, `a b`);
INSERT INTO files.db.special VALUES ('x#1', 'y z', 1), ('x?2', 'y%20z', 2), ('x/3', '', 3), (' x ', 'ü', 4);
SELECT * FROM files.db.special;
--> x  | ü | 4
--> x#1 | y z | 1
--> x/3 |  | 3
--> x?2 | y%20z | 2
SELECT id FROM files.db.special WHERE `n#r` = 'x#1';
--> 1
SELECT partition FROM files.db.special.partitions;
--> { x , ü}
--> {x#1, y z}
--> {x/3, }
--> {x?2, y%20z}
DELETE FROM files.db.special WHERE `a b` = 'y%20z';
SELECT id FROM files.db.special;
--> 1
--> 3
--> 4
-- a value with spaces around it (#15427)
SELECT id FROM files.db.special WHERE `n#r` = 'x';
-- two buckets of different columns (#11090) and one column with two sizes
CREATE TABLE buckets (a INT, b INT) USING iceberg PARTITIONED BY (bucket(4, a), bucket(8, b));
INSERT INTO buckets VALUES (1, 1);
SELECT partition FROM db.buckets.partitions;
--> {0, 4}
ALTER TABLE buckets REPLACE PARTITION FIELD bucket(4, a) WITH bucket(16, a);
INSERT INTO buckets VALUES (1, 1);
SELECT partition FROM db.buckets.partitions;
--> {0, 4}
--> {null, 4}
-- known issue: the name of a partition field depends on how it was added (#16238)
CREATE TABLE added_bucket (a INT) USING iceberg;
ALTER TABLE added_bucket ADD PARTITION FIELD bucket(16, a);
DESCRIBE added_bucket;
--> |  |
--> # Partitioning |  |
--> Part 0 | bucket(16, a) |
--> a | int | null
INSERT INTO added_bucket VALUES (1);
SELECT partition.a_bucket_16 FROM db.added_bucket.partitions;
--> 4
CREATE TABLE created_bucket (a INT) USING iceberg PARTITIONED BY (bucket(16, a));
INSERT INTO created_bucket VALUES (1);
SELECT partition.a_bucket_16 FROM db.created_bucket.partitions;
--> error FIELD_NOT_FOUND
SELECT partition.a_bucket FROM db.created_bucket.partitions;
--> 4
-- years and months of the same column (#12442)
CREATE TABLE redundant (ts TIMESTAMP) USING iceberg PARTITIONED BY (years(ts), months(ts));
--> error IllegalArgumentException: Cannot add redundant partition: 1000: ts_year: year(0) conflicts with 1001: ts_month: month(0)

-- names of tables
-- tables named like metadata tables (#10550, #13388, #13115)
CREATE TABLE files (id INT) USING iceberg;
INSERT INTO files VALUES (1);
SELECT * FROM files;
--> 1
SELECT count(*) FROM db.files.files;
--> 1
CREATE NAMESPACE rest.db;
CREATE TABLE rest.db.entries (id INT) USING iceberg;
SELECT * FROM rest.db.entries;
CREATE TABLE spark_catalog.default.history (id INT) USING iceberg;
INSERT INTO spark_catalog.default.history VALUES (1);
SELECT * FROM spark_catalog.default.history;
--> 1
DROP TABLE IF EXISTS spark_catalog.default.history;
-- upper case (#10758)
CREATE TABLE spark_catalog.default.MyTable (Id INT) USING iceberg;
INSERT INTO spark_catalog.default.mytable VALUES (1);
SELECT ID FROM spark_catalog.default.MYTABLE;
--> 1
DROP TABLE spark_catalog.default.MyTable;
CREATE TABLE MyTable (Id INT) USING iceberg;
SELECT * FROM mytable;
--> error TABLE_OR_VIEW_NOT_FOUND
-- a namespace that still has a view (#14175)
CREATE NAMESPACE views_only;
CREATE VIEW views_only.v AS SELECT 1 AS id;
SHOW TABLES IN views_only;
--> since 4.2: Spark lists the views of a v2 catalog in SHOW TABLES
--> views_only | v | false
DROP NAMESPACE views_only;
--> error NamespaceNotEmptyException: Namespace views_only is not empty. Contains 1 view(s).
SHOW VIEWS IN views_only;
--> views_only | v | false
-- no views at all (#9893)
CREATE NAMESPACE nothing;
SHOW VIEWS IN nothing;

-- properties
-- a property that is not a number is refused (#11435)
CREATE TABLE retries (id INT) USING iceberg TBLPROPERTIES ('commit.retry.num-retries' = 'x');
--> error ValidationException: Table property commit.retry.num-retries must have integer value
-- the metadata log has a limit (#15307)
CREATE TABLE short_log (id INT) USING iceberg TBLPROPERTIES ('write.metadata.previous-versions-max' = '2');
INSERT INTO short_log VALUES (1);
INSERT INTO short_log VALUES (2);
INSERT INTO short_log VALUES (3);
INSERT INTO short_log VALUES (4);
SELECT count(*) FROM db.short_log.metadata_log_entries;
--> 3
-- the default codec (#15236)
SHOW TBLPROPERTIES short_log;
--> current-snapshot-id | <id>
--> format | iceberg/parquet
--> format-version | 2
--> write.metadata.previous-versions-max | 2
--> write.parquet.compression-codec | zstd

-- schema changes in nested types
-- fields in maps and arrays (#11872, #14043)
CREATE TABLE deep (id INT, m MAP<STRING, STRUCT<a: INT>>, st STRUCT<l: ARRAY<MAP<STRING, STRUCT<c: INT, d: STRING>>>>) USING iceberg;
INSERT INTO deep VALUES (1, map('k', named_struct('a', 1)), named_struct('l', array(map('x', named_struct('c', 1, 'd', 'd1')))));
ALTER TABLE deep RENAME COLUMN st.l.element.value.d TO d_1;
ALTER TABLE deep ADD COLUMN m.value.b STRING;
SELECT * FROM deep;
--> 1 | {k={1, null}} | {[{x={1, d1}}]}
SELECT m['k'].b FROM deep;
--> null
SELECT m['k'].a, st.l[0]['x'].d_1 FROM deep;
--> 1 | d1
SELECT map_values(m)[0].b, id FROM deep WHERE m['k'].b IS NULL;
--> null | 1
-- known issue: a parent and its child in one statement (#12223)
CREATE TABLE parents (id INT) USING iceberg;
ALTER TABLE parents ADD COLUMNS (p STRUCT<x: INT>, p.y STRING);
--> error AnalysisException: Missing field p in table validation.db.parents with schema:
--> since 4.0: Spark reports a missing parent field with its own error condition
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
DESCRIBE parents;
--> id | int | null
-- known issue: a partition column that is renamed, and a new column with the old name (#11762)
CREATE TABLE reused (id INT, name STRING) USING iceberg PARTITIONED BY (name);
INSERT INTO reused VALUES (1, 'a');
ALTER TABLE reused RENAME COLUMN name TO name1;
ALTER TABLE reused ADD COLUMN name INT;
--> error IllegalArgumentException: Cannot create identity partition sourced from different field in schema: name
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
INSERT INTO reused VALUES (2, 'b', 2);
--> error INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS
SELECT * FROM reused;
--> 1 | a
SELECT id FROM reused WHERE name1 = 'a';
--> 1
SELECT partition FROM db.reused.partitions;
--> {a}

-- branches and older snapshots
-- metadata tables of a branch, with a filter on the partition (#15273, #11701)
CREATE TABLE branched (x INT, p INT) USING iceberg PARTITIONED BY (p);
INSERT INTO branched VALUES (1, 1);
ALTER TABLE branched CREATE BRANCH br1;
SELECT status FROM db.branched.entries VERSION AS OF 'br1' WHERE data_file.partition.p > 0;
--> 1
SELECT partition FROM db.branched.files VERSION AS OF 'br1';
--> {1}
ALTER TABLE branched ADD PARTITION FIELD bucket(2, x);
INSERT INTO branched VALUES (2, 2);
SELECT partition FROM db.branched.files VERSION AS OF 'br1';
--> {1, null}
-- a branch reads with the schema of the table (#10274), a snapshot with its own (#11162)
ALTER TABLE branched ADD COLUMN y INT;
LET first = SELECT snapshot_id FROM db.branched.refs WHERE name = 'br1';
SELECT * FROM branched VERSION AS OF 'br1';
--> 1 | 1 | null
SELECT * FROM db.branched.branch_br1;
--> 1 | 1 | null
SELECT * FROM branched VERSION AS OF ${first};
--> 1 | 1
SELECT count(y) FROM branched VERSION AS OF ${first};
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
SELECT * FROM db.branched.branch_br1 TIMESTAMP AS OF now();
--> error IllegalArgumentException: Cannot do time-travel based on both table identifier and AS OF
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Can't time travel in branch
-- fast_forward of a table without snapshots (#8849)
CREATE TABLE no_snapshots (id INT) USING iceberg;
ALTER TABLE no_snapshots CREATE BRANCH audit;
INSERT INTO db.no_snapshots.branch_audit VALUES (1);
CALL system.fast_forward('db.no_snapshots', 'main', 'audit');
--> main | null | <id>
SELECT * FROM no_snapshots;
--> 1
-- a table that is written by its path with a branch (#18256)
CREATE TABLE files.db.by_path (id INT) USING iceberg;
INSERT INTO files.db.by_path VALUES (1);
ALTER TABLE files.db.by_path CREATE BRANCH b;
JAVA save ${tmp}/files/db/by_path OPTIONS (branch=b) AS SELECT 2 AS id;
SELECT * FROM files.db.by_path VERSION AS OF 'b';
--> 1
--> 2
SELECT * FROM files.db.by_path;
--> 1

-- replacing
-- from a transform to no partitions, with rollback (#12738, #11524, #11777)
CREATE TABLE rest.db.replaced (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts));
INSERT INTO rest.db.replaced VALUES (1, TIMESTAMP '2024-01-01 00:00:00');
LET before = SELECT snapshot_id FROM rest.db.replaced.refs WHERE name = 'main';
CREATE OR REPLACE TABLE rest.db.replaced USING iceberg AS SELECT id FROM rest.db.replaced;
SELECT * FROM rest.db.replaced;
--> 1
SELECT count(*) FROM rest.db.replaced.history;
--> 2
CALL rest.system.rollback_to_snapshot('db.replaced', ${before});
--> error ValidationException: Cannot roll back to snapshot, not an ancestor of the current state: <id>
CALL rest.system.set_current_snapshot('db.replaced', ${before});
--> <id> | <id>
SELECT * FROM rest.db.replaced VERSION AS OF ${before};
--> 1 | 2024-01-01T00:00:00Z
-- DROP TABLE with PURGE (#14743, #9869)
CREATE TABLE files.db.purged (id INT) USING iceberg;
INSERT INTO files.db.purged VALUES (1);
JAVA listFiles ${tmp}/files/db/purged/data;
--> .parquet x1
DROP TABLE files.db.purged PURGE;
JAVA listFiles ${tmp}/files/db/purged;
--> error NoSuchFileException: ${tmp}/files/db/purged

-- a table with a variant in DESCRIBE (#14655)
CREATE TABLE variant_column (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
DESCRIBE variant_column;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> id | int | null
--> v | variant | null
