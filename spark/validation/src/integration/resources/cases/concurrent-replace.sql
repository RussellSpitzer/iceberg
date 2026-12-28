-- Commands that replace a table while another writer commits to it, from bugs reported by users
CREATE TABLE src (id INT) USING iceberg;
INSERT INTO src VALUES (1);
-- known issue: CREATE OR REPLACE drops the snapshots that another writer committed in the meantime (#16942)
CREATE TABLE files.db.replaced (id INT) USING iceberg;
INSERT INTO files.db.replaced VALUES (0);
CONCURRENTLY CREATE OR REPLACE TABLE files.db.replaced USING iceberg AS SELECT 2 AS id;
CREATE OR REPLACE TABLE files.db.replaced USING iceberg AS SELECT run_concurrent(id) AS id FROM src;
SELECT * FROM files.db.replaced;
--> 1
SELECT operation, summary['total-records'] FROM files.db.replaced.snapshots;
--> append | 1
--> overwrite | 1
-- the same with an append of the other writer
CREATE TABLE files.db.appended (id INT) USING iceberg;
INSERT INTO files.db.appended VALUES (0);
CONCURRENTLY INSERT INTO files.db.appended VALUES (3);
CREATE OR REPLACE TABLE files.db.appended USING iceberg AS SELECT run_concurrent(id) AS id FROM src;
SELECT * FROM files.db.appended;
--> 1
SELECT operation, summary['total-records'] FROM files.db.appended.snapshots;
--> append | 1
--> overwrite | 1
-- INSERT OVERWRITE replaces what it read, and keeps the history
CREATE TABLE files.db.overwritten (id INT) USING iceberg;
INSERT INTO files.db.overwritten VALUES (0);
CONCURRENTLY INSERT INTO files.db.overwritten VALUES (3);
INSERT OVERWRITE files.db.overwritten SELECT run_concurrent(id) FROM src;
SELECT * FROM files.db.overwritten;
--> 1
SELECT operation, summary['total-records'] FROM files.db.overwritten.snapshots;
--> append | 1
--> append | 2
--> overwrite | 1
