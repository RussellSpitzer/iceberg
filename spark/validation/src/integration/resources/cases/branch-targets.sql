-- Commands that should follow a branch, a tag or the write-audit-publish settings, from bugs reported by users
-- write-audit-publish
CREATE TABLE wap (id INT) USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true');
INSERT INTO wap VALUES (1), (2);
INSERT INTO wap VALUES (3);
ALTER TABLE wap CREATE BRANCH audit;
CREATE TABLE src (id INT) USING iceberg;
INSERT INTO src VALUES (4), (5);
SET spark.wap.branch = audit;
--> spark.wap.branch | audit
-- known issue: streaming writes ignore spark.wap.branch since Spark 4.1 (#19417)
JAVA stream validation.db.src OPTIONS (to=validation.db.wap, checkpoint=${tmp}/wap);
RESET spark.wap.branch;
SELECT * FROM wap VERSION AS OF 'main';
--> 1
--> 2
--> 3
--> since 4.1: The Iceberg 4.1 module does not apply spark.wap.branch to streaming writes
--> 1
--> 2
--> 3
--> 4
--> 5
SELECT * FROM wap VERSION AS OF 'audit';
--> 1
--> 2
--> 3
--> 4
--> 5
--> since 4.1: The Iceberg 4.1 module does not apply spark.wap.branch to streaming writes
--> 1
--> 2
--> 3
-- known issue: rewrite_data_files ignores spark.wap.branch and rewrites main (#19686)
SET spark.wap.branch = audit;
--> spark.wap.branch | audit
INSERT INTO wap VALUES (6);
CALL system.rewrite_data_files(table => 'db.wap', options => map('rewrite-all', 'true'));
--> 3 | 1 | <bytes> | 0 | 0
--> since 4.1: The Iceberg 4.1 module does not apply spark.wap.branch to streaming writes
--> 4 | 1 | <bytes> | 0 | 0
RESET spark.wap.branch;
SELECT r.name, s.operation FROM db.wap.refs r JOIN db.wap.snapshots s ON r.snapshot_id = s.snapshot_id;
--> audit | append
--> main | replace
-- known issue: REPLACE TABLE AS SELECT empties main (#19194)
CREATE TABLE replaced (id INT) USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true');
INSERT INTO replaced VALUES (5);
ALTER TABLE replaced CREATE BRANCH audit;
SET spark.wap.branch = audit;
--> spark.wap.branch | audit
REPLACE TABLE replaced USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true') AS SELECT 2 AS id;
RESET spark.wap.branch;
SELECT * FROM replaced;
SELECT * FROM db.replaced.branch_audit;
--> 2
-- several snapshots with one ID cannot be published (#14953)
CREATE TABLE staged (id INT, p STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('write.wap.enabled' = 'true');
SET spark.wap.id = two;
--> spark.wap.id | two
INSERT INTO staged VALUES (1, 'a');
INSERT INTO staged VALUES (2, 'b');
RESET spark.wap.id;
CALL system.publish_changes('db.staged', 'two');
--> error ValidationException: Cannot apply non-unique WAP ID. Found multiple snapshots with WAP ID 'two'
SELECT * FROM staged;
-- staged deletes of a v3 table (#18713)
CREATE TABLE staged_v3 (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read', 'write.wap.enabled' = 'true');
INSERT INTO staged_v3 SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (3) AS v(id);
SET spark.wap.id = delete;
--> spark.wap.id | delete
DELETE FROM staged_v3 WHERE id = 1;
RESET spark.wap.id;
SELECT * FROM staged_v3;
--> 1
--> 2
--> 3
SELECT operation, summary['wap.id'] FROM db.staged_v3.snapshots;
--> append | null
--> delete | delete
CALL system.publish_changes('db.staged_v3', 'delete');
--> <id> | <id>
SELECT * FROM staged_v3;
--> 2
--> 3

-- table names with a branch or a tag
-- known issue: procedures accept a branch in the table name and change main (#19188)
CREATE TABLE files.db.t (id INT) USING iceberg;
INSERT INTO files.db.t VALUES (1);
ALTER TABLE files.db.t CREATE BRANCH b;
INSERT INTO files.db.t.branch_b VALUES (2);
CREATE TABLE spark_catalog.default.added USING parquet LOCATION '${tmp}/added' AS SELECT 100 AS id;
CALL files.system.add_files(table => 'db.t.branch_b', source_table => '`parquet`.`${tmp}/added`');
--> 1 | null
SELECT * FROM files.db.t;
--> 1
--> 100
SELECT * FROM files.db.t.branch_b;
--> 1
--> 2
DROP TABLE spark_catalog.default.added;
CALL files.system.rewrite_data_files(table => 'db.t.branch_b', options => map('rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
SELECT * FROM files.db.t.branch_b;
--> 1
--> 2
-- known issue: a new branch or tag starts from main (#19141)
CREATE TABLE child (id INT) USING iceberg;
INSERT INTO child VALUES (1);
ALTER TABLE child CREATE BRANCH work;
INSERT INTO child VALUES (2);
INSERT INTO db.child.branch_work VALUES (3);
ALTER TABLE db.child.branch_work CREATE BRANCH next;
ALTER TABLE db.child.branch_work CREATE TAG next_tag;
SELECT * FROM db.child.branch_next;
--> 1
--> 2
SELECT * FROM db.child.tag_next_tag;
--> 1
--> 2
-- known issue: UPDATE and MERGE of a tag change the current table before Spark 4.1 (#19118)
CREATE TABLE tagged (id INT, v STRING) USING iceberg;
INSERT INTO tagged VALUES (1, 'one');
INSERT INTO tagged VALUES (2, 'two');
ALTER TABLE tagged CREATE TAG hist;
UPDATE db.tagged.tag_hist SET v = 'changed' WHERE id = 1;
--> since 4.1: The Iceberg 4.1 module rejects row-level commands for a tag or snapshot
--> error IllegalArgumentException: Cannot modify table with time travel
MERGE INTO db.tagged.tag_hist t USING (SELECT 2 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 'merged';
--> since 4.1: The Iceberg 4.1 module rejects row-level commands for a tag or snapshot
--> error IllegalArgumentException: Cannot modify table with time travel
INSERT INTO db.tagged.tag_hist VALUES (9, 'nine');
--> error IllegalArgumentException: Cannot write to table at a specific snapshot: <id>
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Cannot write to table with time travel
DELETE FROM db.tagged.tag_hist WHERE id = 2;
--> error IllegalArgumentException: Cannot delete from table at a specific snapshot: <id>
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Cannot modify table with time travel
SELECT * FROM tagged;
--> 1 | changed
--> 2 | merged
--> since 4.1: The Iceberg 4.1 module rejects row-level commands for a tag or snapshot
--> 1 | one
--> 2 | two
SELECT * FROM db.tagged.tag_hist;
--> 1 | one
--> 2 | two

-- reads and streams of a branch
-- known issue: an incremental read of a branch without an end snapshot returns the rows of main (#19558)
CREATE TABLE diverged (id INT) USING iceberg;
INSERT INTO diverged VALUES (1);
ALTER TABLE diverged CREATE BRANCH test;
LET start = SELECT snapshot_id FROM db.diverged.snapshots;
INSERT INTO diverged VALUES (4);
INSERT INTO db.diverged.branch_test VALUES (5);
JAVA load validation.db.diverged OPTIONS (branch=test, start-snapshot-id=${start});
--> 4
-- known issue: a streaming batch that is replayed on a branch is written twice (#19644)
CREATE TABLE replayed (id INT) USING iceberg;
INSERT INTO replayed VALUES (0);
ALTER TABLE replayed CREATE BRANCH test;
JAVA stream validation.db.src OPTIONS (path=db.replayed.branch_test, checkpoint=${tmp}/replay);
JAVA deleteFile ${tmp}/replay/commits/0;
JAVA stream validation.db.src OPTIONS (path=db.replayed.branch_test, checkpoint=${tmp}/replay);
SELECT * FROM db.replayed.branch_test;
--> 0
--> 4
--> 4
--> 5
--> 5
-- the same on main
JAVA stream validation.db.src OPTIONS (to=validation.db.replayed, checkpoint=${tmp}/replay_main);
JAVA deleteFile ${tmp}/replay_main/commits/0;
JAVA stream validation.db.src OPTIONS (to=validation.db.replayed, checkpoint=${tmp}/replay_main);
SELECT * FROM replayed;
--> 0
--> 4
--> 5

-- known issue: a metadata delete ignores the snapshot properties of the session (#15060)
CREATE TABLE audited (id INT) USING iceberg;
SET `spark.sql.iceberg.snapshot-property.job` = nightly;
--> spark.sql.iceberg.snapshot-property.job | nightly
INSERT INTO audited VALUES (1);
INSERT INTO audited SELECT /*+ COALESCE(1) */ * FROM VALUES (2), (3) AS v(id);
DELETE FROM audited WHERE id = 1;
DELETE FROM audited WHERE id = 2;
UPDATE audited SET id = 30 WHERE id = 3;
RESET `spark.sql.iceberg.snapshot-property.job`;
SELECT operation, summary['job'] FROM db.audited.snapshots;
--> append | nightly
--> append | nightly
--> delete | null
--> overwrite | nightly
--> overwrite | nightly
