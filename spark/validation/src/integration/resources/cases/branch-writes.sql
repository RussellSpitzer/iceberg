-- Row-level writes to a branch, and write-audit-publish
CREATE TABLE t (id INT, dep STRING) USING iceberg PARTITIONED BY (dep) TBLPROPERTIES ('write.wap.enabled' = 'true');
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'a'), (3, 'b') AS v(id, dep);
ALTER TABLE t CREATE BRANCH dev;
INSERT INTO db.t.branch_dev VALUES (4, 'b');
UPDATE db.t.branch_dev SET id = 20 WHERE id = 2;
DELETE FROM db.t.branch_dev WHERE id = 1;
MERGE INTO db.t.branch_dev t USING (SELECT 3 AS id UNION ALL SELECT 5) s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, dep) VALUES (s.id, 'c');
SELECT * FROM db.t.branch_dev;
--> 20 | a
--> 4 | b
--> 5 | c
SELECT * FROM t;
--> 1 | a
--> 2 | a
--> 3 | b
INSERT OVERWRITE db.t.branch_dev SELECT 7, 'z';
SELECT * FROM db.t.branch_dev;
--> 7 | z
TRUNCATE TABLE db.t.branch_dev;
SELECT * FROM db.t.branch_dev;
CALL system.fast_forward('db.t', 'main', 'dev');
--> main | <id> | <id>

SET spark.wap.branch = audit;
--> spark.wap.branch | audit
INSERT INTO t VALUES (8, 'w');
DELETE FROM t WHERE dep = 'a';
SELECT * FROM t;
--> 8 | w
RESET spark.wap.branch;
SELECT * FROM t;
SET spark.wap.id = wap1;
--> spark.wap.id | wap1
INSERT INTO t VALUES (9, 'w');
RESET spark.wap.id;
SELECT id FROM t WHERE id = 9;
CALL system.publish_changes('db.t', 'wap1');
--> <id> | <id>
SELECT id FROM t WHERE id = 9;
--> 9
CALL system.publish_changes('db.t', 'none');
--> error ValidationException: Cannot apply unknown WAP ID 'none'
SET spark.wap.id = wap2;
--> spark.wap.id | wap2
INSERT INTO t VALUES (10, 'w');
RESET spark.wap.id;
LET staged = SELECT snapshot_id FROM db.t.snapshots WHERE summary['wap.id'] = 'wap2';
CALL system.cherrypick_snapshot('db.t', ${staged});
--> <id> | <id>
SELECT id FROM t WHERE id >= 9;
--> 10
--> 9
CALL system.cherrypick_snapshot('db.t', 5);
--> error ValidationException: Cannot cherry-pick unknown snapshot ID: 5
SET spark.wap.branch = audit;
--> spark.wap.branch | audit
SET spark.wap.id = wap3;
--> spark.wap.id | wap3
INSERT INTO t VALUES (11, 'w');
--> error ValidationException: Cannot set both WAP ID and branch, but got ID [wap3] and branch [audit]
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Cannot set both WAP ID and branch, but got ID [wap3] and branch [audit]
