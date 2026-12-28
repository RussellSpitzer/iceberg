-- Limits, start points and resuming of streaming reads, planned with and without a background thread
CREATE TABLE src (id INT) USING iceberg;
INSERT INTO src SELECT /*+ COALESCE(1) */ id FROM range(0, 3);
INSERT INTO src SELECT /*+ COALESCE(1) */ id FROM range(3, 6);
INSERT INTO src SELECT /*+ COALESCE(1) */ id FROM range(6, 9);
CREATE TABLE sync (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.sync, checkpoint=${tmp}/sync, streaming-max-rows-per-micro-batch=3);
SELECT count(*), min(id), max(id) FROM sync;
--> 9 | 0 | 8
SELECT summary['added-records'] FROM db.sync.snapshots;
--> 3
--> 3
--> 3
CREATE TABLE async (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.async, checkpoint=${tmp}/async, async-micro-batch-planning-enabled=true, streaming-max-rows-per-micro-batch=3);
SELECT count(*), min(id), max(id) FROM async;
--> 9 | 0 | 8
SELECT summary['added-records'] FROM db.async.snapshots;
--> 3
--> 3
--> 3
-- both resume where they stopped, also when planning changes
INSERT INTO src VALUES (100);
JAVA stream validation.db.src OPTIONS (to=db.sync, checkpoint=${tmp}/sync, async-micro-batch-planning-enabled=true);
JAVA stream validation.db.src OPTIONS (to=db.async, checkpoint=${tmp}/async);
SELECT count(*), max(id) FROM sync;
--> 10 | 100
SELECT count(*), max(id) FROM async;
--> 10 | 100
SET `spark.sql.iceberg.async-micro-batch-planning-enabled` = true;
--> spark.sql.iceberg.async-micro-batch-planning-enabled | true
-- known issue: with file or row limits and less preloaded data than the backlog, this trigger can stop early
CREATE TABLE files_limit (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.files_limit, checkpoint=${tmp}/files_limit, streaming-max-files-per-micro-batch=2, async-queue-preload-file-limit=50, async-queue-preload-row-limit=50);
SELECT count(*) FROM files_limit;
--> 10
SET `spark.sql.iceberg.async-micro-batch-planning-enabled` = false;
--> spark.sql.iceberg.async-micro-batch-planning-enabled | false
-- the offset names the table, so a checkpoint cannot be used for another table
CREATE TABLE replaced (id INT) USING iceberg;
JAVA stream validation.db.replaced OPTIONS (to=db.sync, checkpoint=${tmp}/empty);
DROP TABLE src;
CREATE TABLE src (id INT) USING iceberg;
INSERT INTO src VALUES (7);
JAVA stream validation.db.src OPTIONS (to=db.sync, checkpoint=${tmp}/sync);
--> error IllegalStateException: Cannot load current offset at snapshot <id>, the snapshot was expired or removed
JAVA stream validation.db.src OPTIONS (to=db.sync, checkpoint=${tmp}/new, streaming-max-rows-per-micro-batch=0);
SELECT DISTINCT json.version, json.scan_all_files, json.position IS NOT NULL FROM (SELECT from_json(value, 'version INT, snapshot_id BIGINT, position BIGINT, scan_all_files BOOLEAN') AS json FROM text.`${tmp}/files_limit/offsets/*` WHERE value LIKE '%snapshot_id%');
--> 1 | false | true
-- the first offset is stored in the checkpoint, not with the files of the in-memory table
JAVA listFiles ${tmp}/files_limit/sources;
--> no extension x1
-- an offset that cannot be read stops the query instead of starting over
CREATE TABLE broken (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.broken, checkpoint=${tmp}/broken);
JAVA writeFile ${tmp}/broken/sources/0/offsets/0 OPTIONS (text={"version":2});
JAVA stream validation.db.src OPTIONS (to=db.broken, checkpoint=${tmp}/broken);
--> error IllegalArgumentException: This version of Iceberg source only supports version 1. Version 2 is not supported.
JAVA writeFile ${tmp}/broken/sources/0/offsets/0 OPTIONS (text={"version":1);
JAVA stream validation.db.src OPTIONS (to=db.broken, checkpoint=${tmp}/broken);
--> error JsonEOFException: Unexpected end-of-input: expected close marker for Object (start marker at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 1])
SELECT * FROM broken;
--> 7
