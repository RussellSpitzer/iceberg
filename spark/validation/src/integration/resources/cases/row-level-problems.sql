-- Row-level commands, overwrites and changelogs, from bugs reported by users
-- which rows a DELETE matches
-- a function of the partition column (#13287)
CREATE TABLE days (id INT, day STRING) USING iceberg PARTITIONED BY (day);
INSERT INTO days VALUES (1, '2024-08-03'), (2, '2024-08-04'), (3, '2024-08-05');
DELETE FROM days WHERE to_date(day, 'yyyy-MM-dd') = DATE '2024-08-04';
SELECT * FROM days;
--> 1 | 2024-08-03
--> 3 | 2024-08-05
SELECT operation FROM db.days.snapshots;
--> append
--> delete
DELETE FROM days WHERE day = 20240803;
--> since 4.0: Spark turned on ANSI mode by default, so invalid casts and overflows fail
--> error CAST_INVALID_INPUT
DELETE FROM days WHERE CAST(day AS DATE) < DATE '2024-08-04';
SELECT * FROM days;
--> 3 | 2024-08-05
-- copy-on-write with statistics of another type (#14239)
CREATE TABLE statuses (id INT, status STRING, deleted INT) USING iceberg PARTITIONED BY (truncate(1, status));
INSERT INTO statuses SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'Deleted', 5), (2, 'Deleted', 50), (3, 'Active', 5) AS v(id, s, d);
DELETE FROM statuses WHERE status = 'Deleted' AND deleted < 10;
SELECT * FROM statuses;
--> 2 | Deleted | 50
--> 3 | Active | 5

-- identifier fields
-- merge-on-read with identifier fields (#11709, #11341)
CREATE TABLE identified (id INT NOT NULL, v STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
ALTER TABLE identified SET IDENTIFIER FIELDS id;
INSERT INTO identified SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c') AS v(id, v);
DELETE FROM identified WHERE id = 1;
UPDATE identified SET v = 'x' WHERE id = 2;
MERGE INTO identified t USING (SELECT 3 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 'y' WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 'z');
SELECT * FROM identified;
--> 2 | x
--> 3 | y
-- known issue: a nested identifier field with equality deletes (#15826)
CREATE TABLE nested_key (st STRUCT<k: INT NOT NULL, s: STRING> NOT NULL, v INT) USING iceberg TBLPROPERTIES ('format-version' = '2');
ALTER TABLE nested_key SET IDENTIFIER FIELDS st.k;
INSERT INTO nested_key SELECT /*+ COALESCE(1) */ named_struct('k', CAST(id AS INT), 's', 'x'), CAST(id AS INT) FROM range(3);
JAVA deleteWhereEqual nested_key OPTIONS (name=nested_key, column=st.k, value=1);
SELECT v FROM nested_key;
--> error IllegalArgumentException: Missing required field: k
SELECT * FROM nested_key;
--> {0, x} | 0
--> {2, x} | 2

-- keys of equality deletes
-- known issue: a FIXED column (#18618)
CREATE TABLE fixed_key (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2');
JAVA addColumn fixed_key OPTIONS (name=f, type=fixed[2]);
REFRESH TABLE fixed_key;
INSERT INTO fixed_key SELECT /*+ COALESCE(1) */ * FROM VALUES (1, X'6161'), (2, X'6262'), (3, X'6363') AS v(id, f);
JAVA deleteWhereEqual fixed_key OPTIONS (name=fixed_key, column=f, value=aa&bb);
SELECT id FROM fixed_key;
--> 1
--> 3
-- known issue: a UUID with another column (#18619)
CREATE TABLE uuid_key (id INT, n INT) USING iceberg TBLPROPERTIES ('format-version' = '2');
JAVA addColumn uuid_key OPTIONS (name=u, type=uuid);
REFRESH TABLE uuid_key;
INSERT INTO uuid_key SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7'), (2, 2, '179c3e09-677c-4bbd-a479-3f349cb785e7') AS v(id, n, u);
JAVA deleteWhereEqual uuid_key OPTIONS (name=uuid_key, column=u|n, value=f79c3e09-677c-4bbd-a479-3f349cb785e7|1);
SELECT id FROM uuid_key;
--> 1
--> 2
-- known issue: a NULL key does not match a struct that is NULL (#19333)
CREATE TABLE null_parent (id INT, st STRUCT<k: INT, s: STRING>) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO null_parent SELECT /*+ COALESCE(1) */ * FROM VALUES (1, named_struct('k', 1, 's', 'x')), (2, NULL), (3, named_struct('k', CAST(NULL AS INT), 's', 'x')) AS v(id, st);
JAVA deleteWhereEqual null_parent OPTIONS (name=null_parent, column=st.k);
SELECT * FROM null_parent;
--> 1 | {1, x}
--> 2 | null
-- known issue: every row is deleted when the query does not read the struct (like #15826)
SELECT id FROM null_parent;
--> 1
--> 2
--> 3
-- known issue: the first query decides which rows later queries delete
CREATE TABLE null_parent_first (id INT, st STRUCT<k: INT, s: STRING>) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO null_parent_first SELECT /*+ COALESCE(1) */ * FROM VALUES (1, named_struct('k', 1, 's', 'x')), (2, NULL), (3, named_struct('k', CAST(NULL AS INT), 's', 'x')) AS v(id, st);
JAVA deleteWhereEqual null_parent_first OPTIONS (name=null_parent_first, column=st.k);
SELECT id FROM null_parent_first;
SELECT * FROM null_parent_first;
--> 1 | {1, x}
--> 3 | {null, x}

-- two queries with different columns in one executor (#15039)
CREATE TABLE cached_deletes (k INT, a INT, b STRING) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO cached_deletes SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT), 'x' FROM range(4);
JAVA deleteWhereEqual cached_deletes OPTIONS (name=cached_deletes, column=k|a, value=1|1);
SELECT a, count(*) FROM cached_deletes GROUP BY a;
--> 0 | 1
--> 2 | 1
--> 3 | 1
SELECT 1, count(*) FROM cached_deletes GROUP BY 1;
--> 1 | 3
SELECT b, count(*) FROM cached_deletes GROUP BY b;
--> x | 3
SELECT count(*) FROM cached_deletes WHERE k > 0;
--> 2
-- copy-on-write after position and equality deletes (#12467)
CREATE TABLE mixed_deletes (id INT, v INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO mixed_deletes SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT) FROM range(6);
DELETE FROM mixed_deletes WHERE id = 0;
JAVA deleteWhereEqual mixed_deletes OPTIONS (name=mixed_deletes, column=id, value=1);
ALTER TABLE mixed_deletes SET TBLPROPERTIES ('write.delete.mode' = 'copy-on-write');
DELETE FROM mixed_deletes WHERE v = 2;
SELECT * FROM mixed_deletes;
--> 3 | 3
--> 4 | 4
--> 5 | 5

-- MERGE
-- an empty source (#11953)
CREATE TABLE target (id INT, v STRING, w INT) USING iceberg;
INSERT INTO target VALUES (1, 'a', 1), (2, 'b', 2);
MERGE INTO target t USING (SELECT * FROM target WHERE false) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM target;
--> 1 | a | 1
--> 2 | b | 2
MERGE INTO target t USING (SELECT * FROM target WHERE false) s ON t.id = s.id WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN DELETE;
SELECT * FROM target;
--> 2 | b | 2
-- a condition that is not true leaves the rows alone (#12558)
MERGE INTO target t USING (SELECT 2 AS id, 'b' AS v, 2 AS w) s ON t.id = s.id WHEN MATCHED AND (t.v != s.v OR t.w != s.w) THEN UPDATE SET *;
SELECT operation, summary['added-records'], summary['deleted-records'] FROM db.target.snapshots;
--> append | 2 | null
--> overwrite | 1 | 1
--> overwrite | 1 | 2
--> overwrite | null | null
-- a source that is filtered on an alias of the target's columns (#12661)
MERGE INTO target AS t USING (SELECT id AS key, v AS category FROM target) AS s ON t.v = s.category AND t.id = s.key WHEN MATCHED THEN UPDATE SET t.w = 10;
SELECT * FROM target;
--> 2 | b | 10
-- a partition condition with a transform function (#10108, #9827)
CREATE TABLE hourly (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (hours(ts));
INSERT INTO hourly VALUES (1, TIMESTAMP '2024-04-04 01:15:53'), (2, TIMESTAMP '2024-04-04 02:15:53');
MERGE INTO hourly t USING (SELECT 1 AS id, TIMESTAMP '2024-04-04 01:30:00' AS ts) s ON t.id = s.id AND system.hours(t.ts) = system.hours(TIMESTAMP '2024-04-04 01:00:00') WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM hourly;
--> 1 | 2024-04-04T01:30:00Z
--> 2 | 2024-04-04T02:15:53Z
-- storage-partitioned joins that split a partition (#10357)
SET spark.sql.sources.v2.bucketing.enabled = true;
--> spark.sql.sources.v2.bucketing.enabled | true
SET spark.sql.sources.v2.bucketing.pushPartValues.enabled = true;
--> spark.sql.sources.v2.bucketing.pushPartValues.enabled | true
SET spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled = true;
--> spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled | true
SET `spark.sql.iceberg.planning.preserve-data-grouping` = true;
--> spark.sql.iceberg.planning.preserve-data-grouping | true
SET spark.sql.autoBroadcastJoinThreshold = -1;
--> spark.sql.autoBroadcastJoinThreshold | -1
CREATE TABLE clustered (p INT, id INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('read.split.target-size' = '100');
INSERT INTO clustered SELECT /*+ COALESCE(1) */ 1, CAST(id AS INT) FROM range(100);
INSERT INTO clustered SELECT /*+ COALESCE(1) */ 1, CAST(id AS INT) FROM range(100, 200);
INSERT INTO clustered SELECT /*+ COALESCE(1) */ 2, CAST(id AS INT) FROM range(10);
SELECT p, count(*) FROM clustered GROUP BY p;
--> 1 | 200
--> 2 | 10
SELECT count(*) FROM (SELECT DISTINCT p FROM clustered);
--> 2
SELECT count(*) FROM clustered a JOIN (SELECT p, max(id) AS id FROM clustered GROUP BY p) b ON a.p = b.p;
--> 210

-- overwrites
-- a condition that matches a part of a file (#10619)
CREATE TABLE entities (id INT, entity STRING) USING iceberg;
INSERT INTO entities SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'E001'), (2, 'E002') AS v(id, entity);
JAVA overwrite entities ON entity = 'E001' AS SELECT 3 AS id, 'E001' AS entity;
--> error ValidationException: Cannot delete file where some, but not all, rows match filter ref(name="entity") == "E001": /db/entities/data/<file>.parquet
SELECT * FROM entities;
--> 1 | E001
--> 2 | E002

-- writes that leave out a column with a default (#19556)
CREATE TABLE left_out (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO left_out VALUES (1);
ALTER TABLE left_out SET TBLPROPERTIES ('write.spark.accept-any-schema' = 'true');
JAVA addColumn left_out OPTIONS (name=d, type=string, default=seed);
REFRESH TABLE left_out;
JAVA append left_out OPTIONS (mergeSchema=true) AS SELECT 2 AS id;
SELECT * FROM left_out;
--> 1 | seed
--> 2 | seed

-- changelogs
-- filters on the metadata columns (#13092)
CREATE TABLE changed (id INT, v STRING) USING iceberg;
INSERT INTO changed VALUES (1, 'a'), (2, 'b');
DELETE FROM changed WHERE id = 1;
SELECT id, _change_type FROM db.changed.changes WHERE _change_type = 'DELETE';
--> error ValidationException: Cannot find field '_change_type' in struct: struct<1: id: optional int, 2: v: optional string>
--> since 4.1: The Iceberg 4.1 module does not push filters on metadata columns of the changelog into the scan
--> 1 | DELETE
SELECT id, _change_type FROM db.changed.changes WHERE _change_ordinal = 0;
--> error ValidationException: Cannot find field '_change_ordinal' in struct: struct<1: id: optional int, 2: v: optional string>
--> since 4.1: The Iceberg 4.1 module does not push filters on metadata columns of the changelog into the scan
--> 1 | INSERT
--> 2 | INSERT
-- only a start time (#11922, #9791)
CALL system.create_changelog_view(table => 'db.changed', options => map('start-timestamp', '1'), changelog_view => 'from_start');
--> from_start
SELECT id, _change_type, _change_ordinal FROM from_start;
--> 1 | DELETE | 1
--> 1 | INSERT | 0
--> 2 | INSERT | 0
-- a table that was rolled back (#10247)
LET start = SELECT min_by(snapshot_id, committed_at) FROM db.changed.snapshots;
CALL system.rollback_to_snapshot('db.changed', ${start});
--> <id> | <id>
INSERT INTO changed VALUES (3, 'c');
CALL system.create_changelog_view(table => 'db.changed', changelog_view => 'rolled_back');
--> rolled_back
SELECT id, _change_type, _change_ordinal FROM rolled_back;
--> 1 | INSERT | 0
--> 2 | INSERT | 0
--> 3 | INSERT | 1

-- write-audit-publish
-- DELETE without a condition (#7851)
CREATE TABLE audited (id INT) USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true');
INSERT INTO audited VALUES (1), (2);
ALTER TABLE audited CREATE BRANCH audit;
SET spark.wap.branch = audit;
--> spark.wap.branch | audit
DELETE FROM audited;
SELECT count(*) FROM audited;
--> 0
RESET spark.wap.branch;
SELECT count(*) FROM audited;
--> 2
SELECT count(*) FROM audited VERSION AS OF 'audit';
--> 0
