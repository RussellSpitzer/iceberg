-- Delete files and maintenance across format versions, from bugs reported by users
-- known issue: a data column named _POS is used as the row position, so another row is deleted (#19404)
CREATE TABLE pos_column (id INT, `_POS` BIGINT NOT NULL) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO pos_column SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 0L), (2, 0L), (3, 0L) AS v(id, p);
DELETE FROM pos_column WHERE id = 3;
SELECT id FROM pos_column;
--> 2
--> 3

-- upgrades from v2 to v3
-- files from before the upgrade get row IDs (#19410)
CREATE TABLE upgraded (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO upgraded VALUES (1);
ALTER TABLE upgraded SET TBLPROPERTIES ('format-version' = '3');
INSERT INTO upgraded VALUES (2);
SELECT readable_metrics.id.lower_bound, first_row_id FROM db.upgraded.files;
--> 1 | 1
--> 2 | 0
-- known issue: compacting some of the delete files after the upgrade brings deleted rows back (#19190)
CREATE TABLE partial (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'partition');
INSERT INTO partial SELECT /*+ COALESCE(1) */ CAST(id AS INT), 1 FROM range(0, 20000);
DELETE FROM partial WHERE id = 1;
DELETE FROM partial WHERE id = 2;
DELETE FROM partial WHERE id >= 10000;
SELECT count(*) FROM partial;
--> 9998
ALTER TABLE partial SET TBLPROPERTIES ('format-version' = '3');
CALL system.rewrite_position_delete_files(table => 'db.partial', options => map('min-input-files', '2', 'min-file-size-bytes', '2500', 'max-file-size-bytes', '1000000', 'target-file-size-bytes', '100000'));
--> 2 | 1 | <bytes> | <bytes>
SELECT count(*) FROM partial;
--> 19998
-- known issue: compacting can write a second deletion vector for a file, and then every read fails (#19374)
CREATE TABLE two_vectors (id BIGINT, k INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'partition');
INSERT INTO two_vectors SELECT /*+ COALESCE(1) */ id, CAST(id % 3 AS INT) FROM range(0, 100);
INSERT INTO two_vectors SELECT /*+ COALESCE(1) */ id, CAST(id % 3 AS INT) FROM range(100, 200);
DELETE FROM two_vectors WHERE id IN (5, 105);
ALTER TABLE two_vectors SET TBLPROPERTIES ('format-version' = '3');
DELETE FROM two_vectors WHERE id = 6;
SELECT count(*) FROM two_vectors;
--> 197
CALL system.rewrite_position_delete_files(table => 'db.two_vectors', options => map('min-input-files', '1', 'min-file-size-bytes', '10', 'max-file-size-bytes', '500', 'target-file-size-bytes', '400'));
--> 1 | 2 | <bytes> | <bytes>
SELECT max(vectors) FROM (SELECT count(*) AS vectors FROM db.two_vectors.delete_files GROUP BY referenced_data_file);
--> 2

-- equality deletes on a nested field
-- known issue: the delete removes every row (#18620)
CREATE TABLE files.db.nested (id INT, st STRUCT<k: INT, s: STRING>) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO files.db.nested SELECT /*+ COALESCE(1) */ CAST(id AS INT), named_struct('k', CAST(id AS INT), 's', 'x') FROM range(0, 4);
JAVA deleteWhereEqual files.db.nested OPTIONS (name=nested, column=st.k, value=2);
SELECT id FROM files.db.nested;

-- cherry-picks
-- known issue: a pick is applied again after the first pick expired (#19405)
CREATE TABLE picked (id INT) USING iceberg;
INSERT INTO picked VALUES (1);
ALTER TABLE picked CREATE BRANCH b;
INSERT INTO db.picked.branch_b VALUES (2);
LET head = SELECT snapshot_id FROM db.picked.refs WHERE name = 'b';
INSERT INTO picked VALUES (3);
CALL system.cherrypick_snapshot('db.picked', ${head});
--> <id> | <id>
CALL system.cherrypick_snapshot('db.picked', ${head});
--> error CherrypickAncestorCommitException: Cannot cherrypick snapshot <id>: already picked to create ancestor <id>
INSERT INTO picked VALUES (4);
CALL system.expire_snapshots(table => 'db.picked', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 0 | 0 | 0 | 0 | 3 | 0
CALL system.cherrypick_snapshot('db.picked', ${head});
--> <id> | <id>
SELECT * FROM picked;
--> 1
--> 2
--> 2
--> 3
--> 4
-- known issue: a pick of a partition overwrite ignores merge-on-read deletes, so a deleted row comes back (#19304)
CREATE TABLE overwritten (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO overwritten SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 1) AS v(id, p);
ALTER TABLE overwritten CREATE BRANCH b;
SET spark.sql.sources.partitionOverwriteMode = dynamic;
--> spark.sql.sources.partitionOverwriteMode | dynamic
INSERT OVERWRITE db.overwritten.branch_b VALUES (1, 1), (2, 1), (3, 1);
RESET spark.sql.sources.partitionOverwriteMode;
DELETE FROM overwritten WHERE id = 2;
LET head = SELECT snapshot_id FROM db.overwritten.refs WHERE name = 'b';
CALL system.cherrypick_snapshot('db.overwritten', ${head});
--> <id> | <id>
SELECT * FROM overwritten;
--> 1 | 1
--> 2 | 1
--> 3 | 1

-- statistics and copies
-- known issue: statistics use the names of the last snapshot after a rename (#19287)
CREATE TABLE files.db.renamed (id INT, a STRING) USING iceberg;
INSERT INTO files.db.renamed VALUES (1, 'x');
ALTER TABLE files.db.renamed RENAME COLUMN a TO a2;
CALL files.system.compute_table_stats(table => 'db.renamed', columns => array('a2'));
--> error IllegalArgumentException: Can't find column a2 in table {
INSERT INTO files.db.renamed VALUES (2, 'y');
CALL files.system.compute_table_stats(table => 'db.renamed', columns => array('a2'));
--> ${tmp}/files/db/renamed/metadata/<id>-<uuid>.stats
-- known issue: the file list of rewrite_table_path does not quote a path with a comma (#19478)
CREATE TABLE files.db.copied (id INT) USING iceberg;
INSERT INTO files.db.copied VALUES (1);
CALL files.system.rewrite_table_path(table => 'db.copied', source_prefix => '${tmp}/files', target_prefix => '${tmp}/west,east', staging_location => '${tmp}/staging');
--> v2.metadata.json | ${tmp}/staging/file-list | 1 | 0
SELECT DISTINCT from_csv(value, 'a STRING, b STRING, c STRING').c IS NULL FROM text.`${tmp}/staging/file-list`;
--> false
-- known issue: it cannot run again into the same place when there are delete files (#16418)
CREATE TABLE files.db.again (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO files.db.again SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2) AS v(id);
DELETE FROM files.db.again WHERE id = 1;
CALL files.system.rewrite_table_path(table => 'db.again', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/again');
--> v3.metadata.json | ${tmp}/again/file-list | 2 | 1
CALL files.system.rewrite_table_path(table => 'db.again', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/again');
--> error FileAlreadyExistsException: File already exists: file:${tmp}/again/db/again/data/<file>-deletes.parquet

-- variants
-- known issue: a variant cannot be written to ORC (#18386)
CREATE TABLE variant_orc (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.format.default' = 'orc');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
INSERT INTO variant_orc SELECT 1, parse_json('{"a": 1}');
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
--> error UnsupportedOperationException: Variant is not supported
SELECT id, to_json(v) FROM variant_orc;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
-- vectorized reads of a shredded array when the table property is not set (#18601)
CREATE TABLE shredded (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3');
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
SET `spark.sql.iceberg.shred-variants` = true;
--> spark.sql.iceberg.shred-variants | true
INSERT INTO shredded VALUES (1, parse_json('{"a": [1, 2]}')), (2, parse_json('{"a": [3]}'));
--> error UNRESOLVED_ROUTINE
--> since 4.0: Spark added the VARIANT type
SELECT id, to_json(v) FROM shredded;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> 1 | {"a":[1,2]}
--> 2 | {"a":[3]}
SET spark.sql.iceberg.vectorization.enabled = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT id, to_json(v) FROM shredded;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added the VARIANT type
--> 1 | {"a":[1,2]}
--> 2 | {"a":[3]}
