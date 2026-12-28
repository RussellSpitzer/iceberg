-- DELETE, UPDATE and MERGE with merge-on-read
CREATE TABLE t (id INT, dep STRING, info STRUCT<c1: INT, c2: INT>) USING iceberg PARTITIONED BY (dep)
TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES
  (1, 'hr', named_struct('c1', 1, 'c2', 1)), (2, 'hr', named_struct('c1', 2, 'c2', 2)), (3, 'it', NULL), (4, 'it', NULL) AS v(id, dep, info);
DELETE FROM t WHERE id = 1;
DELETE FROM t WHERE dep = 'none';
UPDATE t SET info.c1 = -1 WHERE id = 2;
UPDATE t SET dep = 'ops', id = id + 10 WHERE id IN (SELECT 3);
SELECT * FROM t;
--> 13 | ops | null
--> 2 | hr | {-1, 2}
--> 4 | it | null
MERGE INTO t USING (SELECT * FROM VALUES (4, 'new4'), (5, 'new5'), (6, NULL) AS v(id, dep)) s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET dep = s.dep
WHEN NOT MATCHED AND s.dep IS NOT NULL THEN INSERT (id, dep) VALUES (s.id, s.dep)
WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN DELETE;
SELECT * FROM t;
--> 13 | ops | null
--> 4 | new4 | null
--> 5 | new5 | null
MERGE INTO t USING (SELECT * FROM VALUES (4), (4) AS v(id)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = 'dup';
--> error MERGE_CARDINALITY_VIOLATION
MERGE INTO t USING (SELECT 4 AS id, 'x' AS dep) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *;
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
MERGE INTO t USING (SELECT 4 AS id, 'x' AS missing) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET nope = 1;
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
UPDATE t SET id = 'text' WHERE id = 4;
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST
UPDATE t SET info = named_struct('c1', 1) WHERE id = 4;
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
DELETE FROM t WHERE dep = 'new5';
DELETE FROM t WHERE id = (SELECT max(id) FROM t);
SELECT * FROM t;
--> 4 | new4 | null
SELECT operation, count(*) FROM db.t.snapshots GROUP BY operation;
--> append | 1
--> delete | 4
--> overwrite | 3
SELECT content, count(*) FROM db.t.all_files GROUP BY content;
--> 0 | 7
--> 1 | 6
