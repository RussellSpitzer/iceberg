-- MERGE clause combinations and name resolution
CREATE TABLE t (id INT, dep STRING, s STRUCT<a: INT, b: STRING>) USING iceberg;
INSERT INTO t VALUES (1, 'a', named_struct('a', 1, 'b', 'x')), (2, 'b', NULL), (3, 'c', NULL);
CREATE TEMPORARY VIEW src AS SELECT * FROM VALUES (1, 'upd'), (2, 'del'), (4, 'ins'), (5, 'skip') AS src(id, dep);
MERGE INTO t USING src s ON t.id = s.id
WHEN MATCHED AND s.dep = 'upd' THEN UPDATE SET t.dep = s.dep, t.s.b = 'nested'
WHEN MATCHED AND s.dep = 'del' THEN DELETE
WHEN NOT MATCHED AND s.dep = 'ins' THEN INSERT (id, dep) VALUES (s.id, s.dep)
WHEN NOT MATCHED BY SOURCE THEN UPDATE SET dep = concat(dep, '-unmatched');
SELECT * FROM t;
--> 1 | upd | {1, nested}
--> 3 | c-unmatched | null
--> 4 | ins | null
MERGE INTO t USING src s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *;
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = 'x', dep = 'y';
--> error DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS
MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET s = named_struct('a', 1);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET s.a = 'text';
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST
MERGE INTO t USING src s ON t.id = s.id AND rand() > 2 WHEN MATCHED THEN DELETE;
--> error UNSUPPORTED_MERGE_CONDITION.NON_DETERMINISTIC
MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED AND s.id = (SELECT max(id) FROM src) THEN DELETE;
--> error UNSUPPORTED_MERGE_CONDITION.SUBQUERY
MERGE INTO t USING t s ON t.id = s.id WHEN MATCHED THEN UPDATE SET dep = concat(s.dep, '!');
WITH c AS (SELECT 1 AS id) MERGE INTO t USING c ON t.id = c.id WHEN MATCHED THEN DELETE;
SELECT id, dep FROM t;
--> 3 | c-unmatched!
--> 4 | ins!
MERGE INTO t USING src s ON 1 != 1 WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id + 100);
SELECT id FROM t;
--> 101
--> 102
--> 104
--> 105
--> 3
--> 4
MERGE INTO src USING t ON t.id = src.id WHEN MATCHED THEN DELETE;
--> error SparkUnsupportedOperationException: MERGE INTO TABLE is not supported temporarily.
--> since 4.1: Spark replaced the legacy error with UNSUPPORTED_FEATURE.TABLE_OPERATION
--> error UNSUPPORTED_FEATURE.TABLE_OPERATION
UPDATE t AS x SET x.dep = 'aliased' WHERE x.id = 104;
UPDATE t SET dep = 'exists' WHERE EXISTS (SELECT 1 FROM src WHERE src.id + 100 = t.id AND src.dep = 'ins');
DELETE FROM t AS x WHERE x.id IN (SELECT id + 100 FROM src WHERE dep = 'skip');
DELETE FROM t WHERE id NOT IN (SELECT id + 100 FROM src);
DELETE FROM t WHERE id IS NOT DISTINCT FROM NULL;
SELECT id, dep FROM t;
--> 101 | null
--> 102 | null
--> 104 | exists
SELECT operation, summary['added-records'], summary['deleted-records'], summary['spark.merge-into.num-target-rows-inserted'] FROM db.t.snapshots;
--> append | 3 | null | null
--> append | 4 | null | null
--> delete | null | 2 | null
--> delete | null | null | null
--> overwrite | 1 | 2 | null
--> overwrite | 2 | 2 | null
--> overwrite | 2 | 2 | null
--> overwrite | 2 | 3 | null
--> overwrite | 3 | 3 | null
--> overwrite | 3 | 3 | null
--> since 4.1: Spark passes MERGE metrics to the connector, and Iceberg adds them to the snapshot summary
--> append | 3 | null | null
--> append | 4 | null | 4
--> delete | null | 2 | null
--> delete | null | null | null
--> overwrite | 1 | 2 | null
--> overwrite | 2 | 2 | null
--> overwrite | 2 | 2 | null
--> overwrite | 2 | 3 | 0
--> overwrite | 3 | 3 | 0
--> overwrite | 3 | 3 | 1
