-- Structured streaming reads and writes, resumed from a checkpoint
CREATE TABLE src (id INT) USING iceberg;
CREATE TABLE dst (id INT) USING iceberg;
INSERT INTO src VALUES (1);
INSERT INTO src VALUES (2);
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1);
SELECT * FROM dst;
--> 1
--> 2
INSERT INTO src VALUES (3);
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1);
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1);
SELECT * FROM dst;
--> 1
--> 2
--> 3
SELECT operation, summary['added-records'] FROM db.dst.snapshots;
--> append | 1
--> append | 2
CREATE TABLE limited (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.limited, checkpoint=${tmp}/cp2, streaming-max-files-per-micro-batch=1);
SELECT count(*), (SELECT count(*) FROM db.limited.snapshots) FROM limited;
--> 3 | 3
CREATE TABLE counts (count BIGINT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.counts, checkpoint=${tmp}/cp3, output-mode=complete);
SELECT * FROM counts;
--> 3
CREATE TABLE future (id INT) USING iceberg;
JAVA stream validation.db.src OPTIONS (to=db.future, checkpoint=${tmp}/cp4, stream-from-timestamp=4102444800000);
SELECT * FROM future;
CALL system.rewrite_data_files(table => 'db.src', options => map('rewrite-all', 'true'));
--> 3 | 1 | <bytes> | 0 | 0
INSERT INTO src VALUES (4);
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1);
SELECT * FROM dst;
--> 1
--> 2
--> 3
--> 4
DELETE FROM src WHERE id = 4;
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1);
--> error IllegalStateException: Cannot process delete snapshot: <id>, to ignore deletes, set streaming-skip-delete-snapshots=true
JAVA stream validation.db.src OPTIONS (to=db.dst, checkpoint=${tmp}/cp1, streaming-skip-delete-snapshots=true, streaming-skip-overwrite-snapshots=true);
SELECT * FROM dst;
--> 1
--> 2
--> 3
--> 4
