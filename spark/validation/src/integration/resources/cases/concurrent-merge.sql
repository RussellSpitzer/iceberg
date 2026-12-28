-- MERGE with a commit to the target between its read and its write
-- src has one row, and evaluating it runs the concurrent statement
CREATE NAMESPACE files.db;
USE files.db;
CREATE TABLE src (id INT, dep STRING) USING iceberg;
INSERT INTO src VALUES (1, 'new');

-- copy-on-write, serializable
-- insert only
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE cow_serializable_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_1 VALUES (1, 'other');
MERGE INTO cow_serializable_1 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_serializable_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, two clauses
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE cow_serializable_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_2 VALUES (1, 'other');
MERGE INTO cow_serializable_2 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED AND s.dep = 'x' THEN INSERT (id) VALUES (s.id) WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_serializable_2;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, into an empty table
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE cow_serializable_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
CONCURRENTLY INSERT INTO files.db.cow_serializable_3 VALUES (1, 'other');
MERGE INTO cow_serializable_3 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_serializable_3;
--> 1 | new
--> 1 | other
-- insert only, the matching row is deleted meanwhile
CREATE TABLE cow_serializable_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.cow_serializable_4 WHERE id = 1;
MERGE INTO cow_serializable_4 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_serializable_4;
--> 0 | old
-- insert and a MATCHED clause that is never true
CREATE TABLE cow_serializable_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_5 VALUES (1, 'other');
MERGE INTO cow_serializable_5 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED AND false THEN DELETE WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_5/data/<file>.parquet]
SELECT * FROM cow_serializable_5;
--> 0 | old
--> 1 | other
-- update and insert
CREATE TABLE cow_serializable_6 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_6 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_6 VALUES (1, 'other');
MERGE INTO cow_serializable_6 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_6/data/<file>.parquet]
SELECT * FROM cow_serializable_6;
--> 0 | old
--> 1 | other
-- update and insert, into an empty table
CREATE TABLE cow_serializable_7 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
CONCURRENTLY INSERT INTO files.db.cow_serializable_7 VALUES (1, 'other');
MERGE INTO cow_serializable_7 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_7/data/<file>.parquet]
SELECT * FROM cow_serializable_7;
--> 1 | other
-- update of a row that is updated meanwhile
CREATE TABLE cow_serializable_8 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_8 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.cow_serializable_8 SET dep = 'other' WHERE id = 1;
MERGE INTO cow_serializable_8 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/cow_serializable_8/data/<file>.parquet]
SELECT * FROM cow_serializable_8;
--> 0 | old
--> 1 | other
-- condition without the target
CREATE TABLE cow_serializable_9 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'serializable');
INSERT INTO cow_serializable_9 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_serializable_9 VALUES (1, 'other');
MERGE INTO cow_serializable_9 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON false WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_serializable_9;
--> 0 | old
--> 1 | new
--> 1 | other

-- copy-on-write, snapshot
-- insert only
CREATE TABLE cow_snapshot_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_1 VALUES (1, 'other');
MERGE INTO cow_snapshot_1 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, two clauses
CREATE TABLE cow_snapshot_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_2 VALUES (1, 'other');
MERGE INTO cow_snapshot_2 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED AND s.dep = 'x' THEN INSERT (id) VALUES (s.id) WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_2;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, into an empty table
CREATE TABLE cow_snapshot_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
CONCURRENTLY INSERT INTO files.db.cow_snapshot_3 VALUES (1, 'other');
MERGE INTO cow_snapshot_3 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_3;
--> 1 | new
--> 1 | other
-- insert only, the matching row is deleted meanwhile
CREATE TABLE cow_snapshot_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.cow_snapshot_4 WHERE id = 1;
MERGE INTO cow_snapshot_4 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_4;
--> 0 | old
-- insert and a MATCHED clause that is never true
CREATE TABLE cow_snapshot_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_5 VALUES (1, 'other');
MERGE INTO cow_snapshot_5 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED AND false THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_5;
--> 0 | old
--> 1 | new
--> 1 | other
-- update and insert
CREATE TABLE cow_snapshot_6 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_6 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_6 VALUES (1, 'other');
MERGE INTO cow_snapshot_6 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_6;
--> 0 | old
--> 1 | new
--> 1 | other
-- update and insert, into an empty table
CREATE TABLE cow_snapshot_7 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
CONCURRENTLY INSERT INTO files.db.cow_snapshot_7 VALUES (1, 'other');
MERGE INTO cow_snapshot_7 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_7;
--> 1 | new
--> 1 | other
-- update of a row that is updated meanwhile
CREATE TABLE cow_snapshot_8 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_8 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.cow_snapshot_8 SET dep = 'other' WHERE id = 1;
MERGE INTO cow_snapshot_8 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep;
--> error ValidationException: Missing required files to delete: [${tmp}/files/db/cow_snapshot_8/data/<file>.parquet]
SELECT * FROM cow_snapshot_8;
--> 0 | old
--> 1 | other
-- condition without the target
CREATE TABLE cow_snapshot_9 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'copy-on-write', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'copy-on-write', 'write.update.isolation-level' = 'snapshot');
INSERT INTO cow_snapshot_9 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.cow_snapshot_9 VALUES (1, 'other');
MERGE INTO cow_snapshot_9 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON false WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM cow_snapshot_9;
--> 0 | old
--> 1 | new
--> 1 | other

-- merge-on-read, serializable
-- insert only
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE mor_serializable_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_1 VALUES (1, 'other');
MERGE INTO mor_serializable_1 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_serializable_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, two clauses
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE mor_serializable_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_2 VALUES (1, 'other');
MERGE INTO mor_serializable_2 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED AND s.dep = 'x' THEN INSERT (id) VALUES (s.id) WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_serializable_2;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, into an empty table
-- known issue: Spark plans this as an append, so Iceberg does not check for conflicting commits and writes id 1 twice
CREATE TABLE mor_serializable_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
CONCURRENTLY INSERT INTO files.db.mor_serializable_3 VALUES (1, 'other');
MERGE INTO mor_serializable_3 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_serializable_3;
--> 1 | new
--> 1 | other
-- insert only, the matching row is deleted meanwhile
CREATE TABLE mor_serializable_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.mor_serializable_4 WHERE id = 1;
MERGE INTO mor_serializable_4 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_serializable_4;
--> 0 | old
-- insert and a MATCHED clause that is never true
CREATE TABLE mor_serializable_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_5 VALUES (1, 'other');
MERGE INTO mor_serializable_5 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED AND false THEN DELETE WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_5/data/<file>.parquet]
SELECT * FROM mor_serializable_5;
--> 0 | old
--> 1 | other
-- update and insert
CREATE TABLE mor_serializable_6 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_6 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_6 VALUES (1, 'other');
MERGE INTO mor_serializable_6 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_6/data/<file>.parquet]
SELECT * FROM mor_serializable_6;
--> 0 | old
--> 1 | other
-- update and insert, into an empty table
CREATE TABLE mor_serializable_7 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
CONCURRENTLY INSERT INTO files.db.mor_serializable_7 VALUES (1, 'other');
MERGE INTO mor_serializable_7 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_7/data/<file>.parquet]
SELECT * FROM mor_serializable_7;
--> 1 | other
-- update of a row that is updated meanwhile
CREATE TABLE mor_serializable_8 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_8 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.mor_serializable_8 SET dep = 'other' WHERE id = 1;
MERGE INTO mor_serializable_8 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep;
--> error ValidationException: Found conflicting files that can contain records matching true: [${tmp}/files/db/mor_serializable_8/data/<file>.parquet]
SELECT * FROM mor_serializable_8;
--> 0 | old
--> 1 | other
-- condition without the target
CREATE TABLE mor_serializable_9 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'serializable', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'serializable', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'serializable');
INSERT INTO mor_serializable_9 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_serializable_9 VALUES (1, 'other');
MERGE INTO mor_serializable_9 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON false WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_serializable_9;
--> 0 | old
--> 1 | new
--> 1 | other

-- merge-on-read, snapshot
-- insert only
CREATE TABLE mor_snapshot_1 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_1 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_1 VALUES (1, 'other');
MERGE INTO mor_snapshot_1 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_1;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, two clauses
CREATE TABLE mor_snapshot_2 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_2 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_2 VALUES (1, 'other');
MERGE INTO mor_snapshot_2 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED AND s.dep = 'x' THEN INSERT (id) VALUES (s.id) WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_2;
--> 0 | old
--> 1 | new
--> 1 | other
-- insert only, into an empty table
CREATE TABLE mor_snapshot_3 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
CONCURRENTLY INSERT INTO files.db.mor_snapshot_3 VALUES (1, 'other');
MERGE INTO mor_snapshot_3 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_3;
--> 1 | new
--> 1 | other
-- insert only, the matching row is deleted meanwhile
CREATE TABLE mor_snapshot_4 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_4 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY DELETE FROM files.db.mor_snapshot_4 WHERE id = 1;
MERGE INTO mor_snapshot_4 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_4;
--> 0 | old
-- insert and a MATCHED clause that is never true
CREATE TABLE mor_snapshot_5 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_5 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_5 VALUES (1, 'other');
MERGE INTO mor_snapshot_5 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED AND false THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_5;
--> 0 | old
--> 1 | new
--> 1 | other
-- update and insert
CREATE TABLE mor_snapshot_6 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_6 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_6 VALUES (1, 'other');
MERGE INTO mor_snapshot_6 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_6;
--> 0 | old
--> 1 | new
--> 1 | other
-- update and insert, into an empty table
CREATE TABLE mor_snapshot_7 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
CONCURRENTLY INSERT INTO files.db.mor_snapshot_7 VALUES (1, 'other');
MERGE INTO mor_snapshot_7 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_7;
--> 1 | new
--> 1 | other
-- update of a row that is updated meanwhile
CREATE TABLE mor_snapshot_8 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_8 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old'), (1, 'old') AS v(id, dep);
CONCURRENTLY UPDATE files.db.mor_snapshot_8 SET dep = 'other' WHERE id = 1;
MERGE INTO mor_snapshot_8 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = s.dep;
--> error ValidationException: Found new conflicting delete files that can apply to records matching true: [${tmp}/files/db/mor_snapshot_8/data/<file>-deletes.parquet]
SELECT * FROM mor_snapshot_8;
--> 0 | old
--> 1 | other
-- condition without the target
CREATE TABLE mor_snapshot_9 (id INT, dep STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.merge.isolation-level' = 'snapshot', 'write.delete.mode' = 'merge-on-read', 'write.delete.isolation-level' = 'snapshot', 'write.update.mode' = 'merge-on-read', 'write.update.isolation-level' = 'snapshot');
INSERT INTO mor_snapshot_9 SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'old') AS v(id, dep);
CONCURRENTLY INSERT INTO files.db.mor_snapshot_9 VALUES (1, 'other');
MERGE INTO mor_snapshot_9 t USING (SELECT run_concurrent(id) AS id, dep FROM src) s ON false WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM mor_snapshot_9;
--> 0 | old
--> 1 | new
--> 1 | other
