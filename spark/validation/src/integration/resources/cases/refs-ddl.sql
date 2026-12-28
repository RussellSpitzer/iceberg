-- Branch and tag DDL
CREATE TABLE t (id INT) USING iceberg;
ALTER TABLE t CREATE TAG early;
--> error IllegalArgumentException: Cannot complete create or replace tag operation on db.t, main has no snapshot
ALTER TABLE t CREATE BRANCH empty;
INSERT INTO t VALUES (1);
LET s1 = SELECT snapshot_id FROM db.t.snapshots ORDER BY committed_at DESC LIMIT 1;
INSERT INTO t VALUES (2);
ALTER TABLE t CREATE BRANCH b1 AS OF VERSION ${s1} RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS 3 HOURS;
ALTER TABLE t CREATE TAG t1 AS OF VERSION ${s1} RETAIN 5 DAYS;
ALTER TABLE t CREATE BRANCH b1;
--> error IllegalArgumentException: Ref b1 already exists
ALTER TABLE t CREATE BRANCH IF NOT EXISTS b1;
ALTER TABLE t CREATE TAG b1;
--> error IllegalArgumentException: Ref b1 already exists
ALTER TABLE t CREATE OR REPLACE TAG t2;
ALTER TABLE t CREATE TAG bad AS OF VERSION 5;
--> error ValidationException: Cannot set bad to unknown snapshot: 5
SELECT name, type, max_reference_age_in_ms, min_snapshots_to_keep, max_snapshot_age_in_ms FROM db.t.refs;
--> b1 | BRANCH | 604800000 | 2 | 10800000
--> empty | BRANCH | null | null | null
--> main | BRANCH | null | null | null
--> t1 | TAG | 432000000 | null | null
--> t2 | TAG | null | null | null
SELECT * FROM db.t.branch_b1;
--> 1
INSERT INTO db.t.branch_new VALUES (9);
--> error ValidationException: Cannot use branch (does not exist): new
INSERT INTO db.t.tag_t1 VALUES (9);
--> error IllegalArgumentException: Cannot write to table at a specific snapshot: <id>
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Cannot write to table with time travel
ALTER TABLE t REPLACE BRANCH b1 AS OF VERSION ${s1};
ALTER TABLE t REPLACE TAG t1;
SELECT * FROM t VERSION AS OF 't1';
--> 1
--> 2
ALTER TABLE t REPLACE BRANCH missing;
--> error IllegalArgumentException: Branch does not exist: missing
ALTER TABLE t DROP BRANCH b1;
ALTER TABLE t DROP BRANCH b1;
--> error IllegalArgumentException: Branch does not exist: b1
ALTER TABLE t DROP BRANCH IF EXISTS b1;
ALTER TABLE t DROP TAG t1;
ALTER TABLE t DROP BRANCH main;
--> error IllegalArgumentException: Cannot remove main branch
SELECT name, type FROM db.t.refs;
--> empty | BRANCH
--> main | BRANCH
--> t2 | TAG
ALTER TABLE validation.db.missing CREATE BRANCH b;
--> error TABLE_OR_VIEW_NOT_FOUND
