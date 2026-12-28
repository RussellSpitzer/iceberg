-- UPDATE and DELETE with a commit to the target between their read and their write
-- src has one row, and evaluating it runs the concurrent statement
CREATE NAMESPACE files.db;
USE files.db;
CREATE TABLE src (id INT, dep STRING) USING iceberg;
INSERT INTO src VALUES (1, 'new');

-- copy-on-write, serializable
-- UPDATE, a matching row is added meanwhile
CREATE TABLE cow_serializable_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_1 VALUES (1, 'other');
UPDATE cow_serializable_1 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_1/data/<file>.parquet]
SELECT * FROM cow_serializable_1;
--> 0 | old
--> 1 | old
--> 1 | other
-- UPDATE, the row is deleted meanwhile
CREATE TABLE cow_serializable_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.cow_serializable_2 WHERE id = 1;
UPDATE cow_serializable_2 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_2/data/<file>.parquet]
SELECT * FROM cow_serializable_2;
--> 0 | old
-- DELETE, a matching row is added meanwhile
CREATE TABLE cow_serializable_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_3 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_3 VALUES (1, 'other');
DELETE FROM cow_serializable_3 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_3/data/<file>.parquet]
SELECT * FROM cow_serializable_3;
--> 0 | old
--> 1 | old
--> 1 | other
-- DELETE, the row is updated meanwhile
CREATE TABLE cow_serializable_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.cow_serializable_4 SET dep = 'other' WHERE id = 1;
DELETE FROM cow_serializable_4 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_4/data/<file>.parquet]
SELECT * FROM cow_serializable_4;
--> 0 | old
--> 1 | other
-- DELETE without a match, a matching row is added meanwhile
CREATE TABLE cow_serializable_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_5 VALUES (1, 'other');
DELETE FROM cow_serializable_5 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_5/data/<file>.parquet]
SELECT * FROM cow_serializable_5;
--> 0 | old
--> 1 | other

-- copy-on-write, snapshot
-- UPDATE, a matching row is added meanwhile
CREATE TABLE cow_snapshot_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_1 VALUES (1, 'other');
UPDATE cow_snapshot_1 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM cow_snapshot_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- UPDATE, the row is deleted meanwhile
CREATE TABLE cow_snapshot_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.cow_snapshot_2 WHERE id = 1;
UPDATE cow_snapshot_2 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Missing required files to delete: [${tmp}/files/db/cow_snapshot_2/data/<file>.parquet]
SELECT * FROM cow_snapshot_2;
--> 0 | old
-- DELETE, a matching row is added meanwhile
CREATE TABLE cow_snapshot_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_3 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_3 VALUES (1, 'other');
DELETE FROM cow_snapshot_3 WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM cow_snapshot_3;
--> 0 | old
--> 1 | other
-- DELETE, the row is updated meanwhile
CREATE TABLE cow_snapshot_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.cow_snapshot_4 SET dep = 'other' WHERE id = 1;
DELETE FROM cow_snapshot_4 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Missing required files to delete: [${tmp}/files/db/cow_snapshot_4/data/<file>.parquet]
SELECT * FROM cow_snapshot_4;
--> 0 | old
--> 1 | other
-- DELETE without a match, a matching row is added meanwhile
CREATE TABLE cow_snapshot_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_5 VALUES (1, 'other');
DELETE FROM cow_snapshot_5 WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM cow_snapshot_5;
--> 0 | old
--> 1 | other

-- merge-on-read, serializable
-- UPDATE, a matching row is added meanwhile
CREATE TABLE mor_serializable_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_1 VALUES (1, 'other');
UPDATE mor_serializable_1 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_1/data/<file>.parquet]
SELECT * FROM mor_serializable_1;
--> 0 | old
--> 1 | old
--> 1 | other
-- UPDATE, the row is deleted meanwhile
CREATE TABLE mor_serializable_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.mor_serializable_2 WHERE id = 1;
UPDATE mor_serializable_2 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found new conflicting delete files that can apply to records matching true: [${tmp}/files/db/mor_serializable_2/data/<file>-deletes.parquet]
SELECT * FROM mor_serializable_2;
--> 0 | old
-- DELETE, a matching row is added meanwhile
CREATE TABLE mor_serializable_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_3 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_3 VALUES (1, 'other');
DELETE FROM mor_serializable_3 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_3/data/<file>.parquet]
SELECT * FROM mor_serializable_3;
--> 0 | old
--> 1 | old
--> 1 | other
-- DELETE, the row is updated meanwhile
CREATE TABLE mor_serializable_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.mor_serializable_4 SET dep = 'other' WHERE id = 1;
DELETE FROM mor_serializable_4 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_4/data/<file>.parquet]
SELECT * FROM mor_serializable_4;
--> 0 | old
--> 1 | other
-- DELETE without a match, a matching row is added meanwhile
CREATE TABLE mor_serializable_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_5 VALUES (1, 'other');
DELETE FROM mor_serializable_5 WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_5/data/<file>.parquet]
SELECT * FROM mor_serializable_5;
--> 0 | old
--> 1 | other

-- merge-on-read, snapshot
-- UPDATE, a matching row is added meanwhile
CREATE TABLE mor_snapshot_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_1 VALUES (1, 'other');
UPDATE mor_snapshot_1 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM mor_snapshot_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- UPDATE, the row is deleted meanwhile
CREATE TABLE mor_snapshot_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.mor_snapshot_2 WHERE id = 1;
UPDATE mor_snapshot_2 SET dep = 'new' WHERE id IN (SELECT run_concurrent(id) FROM src);
--> error ValidationException: Found new conflicting delete files that can apply to records matching true: [${tmp}/files/db/mor_snapshot_2/data/<file>-deletes.parquet]
SELECT * FROM mor_snapshot_2;
--> 0 | old
-- DELETE, a matching row is added meanwhile
CREATE TABLE mor_snapshot_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_3 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_3 VALUES (1, 'other');
DELETE FROM mor_snapshot_3 WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM mor_snapshot_3;
--> 0 | old
--> 1 | other
-- DELETE, the row is updated meanwhile
CREATE TABLE mor_snapshot_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.mor_snapshot_4 SET dep = 'other' WHERE id = 1;
DELETE FROM mor_snapshot_4 WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM mor_snapshot_4;
--> 0 | old
--> 1 | other
-- DELETE without a match, a matching row is added meanwhile
CREATE TABLE mor_snapshot_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_5 VALUES (1, 'other');
DELETE FROM mor_snapshot_5 WHERE id IN (SELECT run_concurrent(id) FROM src);
SELECT * FROM mor_snapshot_5;
--> 0 | old
--> 1 | other
