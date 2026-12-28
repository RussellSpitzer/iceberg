-- Streams that start again after maintenance, from bugs reported by users
-- application conf spark.sql.shuffle.partitions=2
-- known issue: the snapshot of the checkpoint expired after snapshots that the stream skips (#19484)
CREATE TABLE files.db.source (id INT) USING iceberg;
INSERT INTO files.db.source VALUES (1);
INSERT INTO files.db.source VALUES (2);
CREATE TABLE files.db.sink (id INT) USING iceberg;
JAVA stream files.db.source OPTIONS (to=files.db.sink, checkpoint=${tmp}/skipped);
LET last = SELECT snapshot_id FROM files.db.source.refs WHERE name = 'main';
CALL files.system.rewrite_manifests('db.source');
--> 2 | 1
JAVA stream files.db.source OPTIONS (to=files.db.sink, checkpoint=${tmp}/skipped);
CALL files.system.rewrite_data_files(table => 'db.source', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
CALL files.system.expire_snapshots(table => 'db.source', snapshot_ids => ARRAY(${last}));
--> 0 | 0 | 0 | 1 | 1 | 0
JAVA stream files.db.source OPTIONS (to=files.db.sink, checkpoint=${tmp}/skipped);
--> error IllegalStateException: Cannot find snapshot after <id>: not an ancestor of table's current snapshot
INSERT INTO files.db.source VALUES (3);
REFRESH TABLE files.db.source;
JAVA stream files.db.source OPTIONS (to=files.db.sink, checkpoint=${tmp}/skipped);
--> error IllegalStateException: Cannot find snapshot after <id>: not an ancestor of table's current snapshot
REFRESH TABLE files.db.sink;
SELECT * FROM files.db.sink;
--> 1
--> 2

-- known issue: the first snapshot expired, but the checkpoint is past it (#18000)
CREATE TABLE files.db.advanced (id INT) USING iceberg;
INSERT INTO files.db.advanced VALUES (1);
LET first = SELECT snapshot_id FROM files.db.advanced.refs WHERE name = 'main';
CREATE TABLE files.db.advanced_sink (id INT) USING iceberg;
JAVA stream files.db.advanced OPTIONS (to=files.db.advanced_sink, checkpoint=${tmp}/advanced);
INSERT INTO files.db.advanced VALUES (2);
JAVA stream files.db.advanced OPTIONS (to=files.db.advanced_sink, checkpoint=${tmp}/advanced);
CALL files.system.expire_snapshots(table => 'db.advanced', snapshot_ids => ARRAY(${first}));
--> 0 | 0 | 0 | 0 | 1 | 0
INSERT INTO files.db.advanced VALUES (3);
JAVA stream files.db.advanced OPTIONS (to=files.db.advanced_sink, checkpoint=${tmp}/advanced);
--> error IllegalStateException: Cannot load current offset at snapshot <id>, the snapshot was expired or removed
REFRESH TABLE files.db.advanced_sink;
SELECT * FROM files.db.advanced_sink;
--> 1
--> 2

-- a stream that starts after the oldest snapshots expired (#18068)
CREATE TABLE files.db.late (id INT) USING iceberg;
INSERT INTO files.db.late VALUES (1);
INSERT INTO files.db.late VALUES (2);
CALL files.system.expire_snapshots(table => 'db.late', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 0 | 0 | 0 | 0 | 1 | 0
CREATE TABLE files.db.late_sink (id INT) USING iceberg;
JAVA stream files.db.late OPTIONS (to=files.db.late_sink, checkpoint=${tmp}/late);
REFRESH TABLE files.db.late_sink;
SELECT * FROM files.db.late_sink;
--> 2

-- compactions between the appends do not use up the limit of a batch (#17001, #10117, #12444)
CREATE TABLE mixed (id INT) USING iceberg;
INSERT INTO mixed VALUES (1);
INSERT INTO mixed VALUES (2);
CALL system.rewrite_data_files(table => 'db.mixed', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
INSERT INTO mixed VALUES (3);
CALL system.rewrite_manifests('db.mixed');
--> 2 | 1
INSERT INTO mixed VALUES (4);
INSERT INTO mixed VALUES (5);
CREATE TABLE mixed_sink (id INT) USING iceberg;
JAVA stream validation.db.mixed OPTIONS (to=db.mixed_sink, checkpoint=${tmp}/mixed, streaming-max-files-per-micro-batch=2, streaming-skip-overwrite-snapshots=true);
SELECT * FROM mixed_sink;
--> 1
--> 2
--> 3
--> 4
--> 5
SELECT summary['added-records'] FROM db.mixed_sink.snapshots;
--> 1
--> 2
--> 2
CREATE TABLE mixed_async (id INT) USING iceberg;
JAVA stream validation.db.mixed OPTIONS (to=db.mixed_async, checkpoint=${tmp}/mixed_async, streaming-max-files-per-micro-batch=2, async-micro-batch-planning-enabled=true);
SELECT * FROM mixed_async;
--> 1
--> 2
--> 3
--> 4
--> 5

-- a start in the future reads nothing that is older than it
CREATE TABLE future (id INT) USING iceberg;
INSERT INTO future VALUES (1);
CREATE TABLE future_sink (id INT) USING iceberg;
JAVA stream validation.db.future OPTIONS (to=db.future_sink, checkpoint=${tmp}/future, stream-from-timestamp=4102444800000);
SELECT * FROM future_sink;
INSERT INTO future VALUES (2);
JAVA stream validation.db.future OPTIONS (to=db.future_sink, checkpoint=${tmp}/future, stream-from-timestamp=4102444800000);
SELECT * FROM future_sink;

-- a start that moves between two runs does not skip data (#10156)
CREATE TABLE moved_sink (id INT) USING iceberg;
JAVA stream validation.db.future OPTIONS (to=db.moved_sink, checkpoint=${tmp}/moved, stream-from-timestamp=1);
INSERT INTO future VALUES (3);
JAVA stream validation.db.future OPTIONS (to=db.moved_sink, checkpoint=${tmp}/moved, stream-from-timestamp=4102444800000);
SELECT * FROM moved_sink;
--> 1
--> 2
--> 3

-- writes into tables with partition transforms and a sort order (#7226)
CREATE TABLE times (id INT, ts TIMESTAMP) USING iceberg;
INSERT INTO times VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), (2, TIMESTAMP '2024-01-02 00:00:00');
CREATE TABLE times_sink (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts), bucket(4, id));
ALTER TABLE times_sink WRITE ORDERED BY id;
JAVA stream validation.db.times OPTIONS (to=db.times_sink, checkpoint=${tmp}/times);
SELECT * FROM times_sink;
--> 1 | 2024-01-01T00:00:00Z
--> 2 | 2024-01-02T00:00:00Z
SELECT count(*) FROM db.times_sink.files;
--> 2

-- a stream whose source gets a new column between two runs
CREATE TABLE grown (id INT) USING iceberg;
INSERT INTO grown VALUES (1);
CREATE TABLE grown_sink (id INT) USING iceberg;
JAVA stream validation.db.grown OPTIONS (to=db.grown_sink, checkpoint=${tmp}/grown);
ALTER TABLE grown ADD COLUMN v STRING;
ALTER TABLE grown_sink ADD COLUMN v STRING;
INSERT INTO grown VALUES (2, 'x');
JAVA stream validation.db.grown OPTIONS (to=db.grown_sink, checkpoint=${tmp}/grown);
SELECT * FROM grown_sink;
--> 1 | null
--> 2 | x
