-- Compaction, cleanup and statistics, on a catalog with real files
CREATE NAMESPACE files.db;
USE files.db;
CREATE TABLE t (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES (3, 'c', 'x'), (1, 'a', 'x') AS v(id, data, p);
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES (2, 'b', 'x'), (4, 'd', 'x') AS v(id, data, p);
INSERT INTO t VALUES (5, 'e', 'y');
DELETE FROM t WHERE id = 3;
DELETE FROM t WHERE id = 4;
SELECT content, record_count FROM db.t.files;
--> 0 | 1
--> 0 | 2
--> 0 | 2
--> 1 | 1
--> 1 | 1
SELECT pos, partition, spec_id FROM db.t.position_deletes;
--> 0 | {x} | 0
--> 1 | {x} | 0
CALL system.rewrite_position_delete_files(table => 'db.t', options => map('rewrite-all', 'true'));
--> 2 | 2 | <bytes> | <bytes>
CALL system.rewrite_data_files(table => 'db.t', strategy => 'sort', sort_order => 'id DESC NULLS LAST', where => 'p = "x"', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
SELECT content, record_count FROM db.t.files;
--> 0 | 1
--> 0 | 2
--> 1 | 1
--> 1 | 1
CALL system.rewrite_data_files(table => 'db.t', strategy => 'sort', sort_order => 'zorder(id, data)', options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'));
--> 2 | 2 | <bytes> | 0 | 0
CALL system.rewrite_data_files(table => 'db.t', strategy => 'nope');
--> error IllegalArgumentException: unsupported strategy: nope. Only binpack or sort is supported
CALL system.rewrite_data_files(table => 'db.t', options => map('nope', '1'));
--> error IllegalArgumentException: Cannot use options [nope], they are not supported by the action or the rewriter BIN-PACK
CALL system.rewrite_data_files(table => 'db.t', where => 'nope = 1');
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
SELECT * FROM t;
--> 1 | a | x
--> 2 | b | x
--> 5 | e | y
CALL system.rewrite_manifests('db.t');
--> 3 | 1
CALL system.compute_table_stats(table => 'db.t', columns => array('id', 'data'));
--> ${tmp}/files/db/t/metadata/<id>-<uuid>.stats
CALL system.compute_partition_stats('db.t');
--> ${tmp}/files/db/t/metadata/partition-stats-<id>-<uuid>.parquet
CALL system.expire_snapshots(table => 'db.t', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 4 | 4 | 0 | 14 | 8 | 0
SELECT count(*) FROM db.t.snapshots;
--> 1
SELECT * FROM t;
--> 1 | a | x
--> 2 | b | x
--> 5 | e | y
CALL system.expire_snapshots(table => 'db.t', retain_last => 0);
--> error IllegalArgumentException: Number of snapshots to retain must be at least 1, cannot be: 0
CALL system.remove_orphan_files(table => 'db.t', older_than => TIMESTAMP '2100-01-01 00:00:00');
--> error IllegalArgumentException: Cannot remove orphan files with an interval less than 24 hours. Executing this procedure with a short interval may corrupt the table if other operations are happening at the same time. If you are absolutely confident that no concurrent operations will be affected by removing orphan files with such a short interval, you can use the Action API to remove orphan files with an arbitrary interval.
CALL system.remove_orphan_files(table => 'db.t', dry_run => true);
CALL system.remove_orphan_files(table => 'db.t', older_than => TIMESTAMP '2000-01-01 00:00:00', prefix_mismatch_mode => 'nope');
--> error IllegalArgumentException: No enum constant org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode.NOPE
CALL system.repair_table('db.t');
--> 0 | 0
CREATE TABLE path_src (id INT) USING iceberg;
INSERT INTO path_src VALUES (1);
CALL system.rewrite_table_path(table => 'db.path_src', source_prefix => '${tmp}/files', target_prefix => '${tmp}/copy', staging_location => '${tmp}/staging');
--> v2.metadata.json | ${tmp}/staging/file-list | 1 | 0
LET meta = SELECT file FROM db.path_src.metadata_log_entries ORDER BY timestamp DESC LIMIT 1;
CALL spark_catalog.system.register_table('spark_catalog.default.registered', '${meta}');
--> <id> | 1 | 1
SELECT * FROM t WHERE id IN (SELECT id FROM t WHERE id > 1);
--> 2 | b | x
--> 5 | e | y
