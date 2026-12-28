-- Tags, branches and per-query options
CREATE TABLE t (id INT, dep STRING) USING iceberg PARTITIONED BY (dep);
INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'hr'), (2, 'it'), (3, 'it') AS v(id, dep);
ALTER TABLE t CREATE TAG v1;
ALTER TABLE t CREATE BRANCH b;
INSERT INTO t VALUES (4, 'hr');
INSERT INTO db.t.branch_b VALUES (5, 'hr');
SELECT * FROM t VERSION AS OF 'v1';
--> 1 | hr
--> 2 | it
--> 3 | it
SELECT * FROM t VERSION AS OF 'b';
--> 1 | hr
--> 2 | it
--> 3 | it
--> 5 | hr
SELECT * FROM db.t.tag_v1;
--> 1 | hr
--> 2 | it
--> 3 | it
SELECT * FROM t VERSION AS OF 'missing';
--> error ValidationException: Cannot find matching snapshot ID or reference name for version missing
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Cannot find matching snapshot ID or reference name for version missing
SELECT * FROM t VERSION AS OF 123;
--> error IllegalArgumentException: Cannot find snapshot with ID 123
SELECT * FROM t TIMESTAMP AS OF '1990-01-01';
--> error IllegalArgumentException: Cannot find a snapshot older than 1990-01-01T00:00:00+00:00
SELECT * FROM db.t.branch_b VERSION AS OF 'v1';
--> error IllegalArgumentException: Cannot do time-travel based on both table identifier and AS OF
--> since 4.1: The Iceberg 4.1 module reworked time travel and branch checks, same rule with a new message
--> error IllegalArgumentException: Can't time travel in branch
SELECT a.id, b.id FROM t a FULL OUTER JOIN t VERSION AS OF 'v1' b ON a.id = b.id;
--> 1 | 1
--> 2 | 2
--> 3 | 3
--> 4 | null
DELETE FROM db.t.branch_b WHERE dep = 'it';
SELECT * FROM t VERSION AS OF 'b';
--> 1 | hr
--> 5 | hr
SELECT count(*) FROM t;
--> 4

-- options on writes must reach Iceberg or be rejected, whatever path Spark picks for the statement
INSERT INTO t WITH ('snapshot-property.k' = 'insert') VALUES (6, 'ops');
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark added the WITH options clause to INSERT
SELECT summary['k'] FROM db.t.snapshots WHERE summary['k'] IS NOT NULL;
--> since 4.0: Spark added the WITH options clause to INSERT
--> insert
UPDATE t WITH ('branch' = 'b') SET id = 50 WHERE id = 5;
--> error PARSE_SYNTAX_ERROR
DELETE FROM t WITH ('branch' = 'b') WHERE id = 2;
--> error PARSE_SYNTAX_ERROR
DELETE FROM t WITH ('branch' = 'b') WHERE dep = 'hr';
--> error PARSE_SYNTAX_ERROR
MERGE INTO t WITH ('branch' = 'b') USING (SELECT 1 AS other) s ON id = other WHEN MATCHED THEN DELETE;
--> error PARSE_SYNTAX_ERROR
SELECT * FROM t;
--> 1 | hr
--> 2 | it
--> 3 | it
--> 4 | hr
--> since 4.0: Spark added the WITH options clause to INSERT
--> 1 | hr
--> 2 | it
--> 3 | it
--> 4 | hr
--> 6 | ops
SELECT * FROM t VERSION AS OF 'b';
--> 1 | hr
--> 5 | hr
