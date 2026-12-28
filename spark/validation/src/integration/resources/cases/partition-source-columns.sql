-- Partition fields that are dropped, renamed or added back, from bugs reported by users
-- a dropped source column
-- known issue: metadata tables fail after the source column of an old partition field is dropped (#19435, #10234)
CREATE TABLE dropped (id INT, date STRING, time STRING) USING iceberg PARTITIONED BY (date, time) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO dropped SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'd1', 't1'), (2, 'd1', 't1') AS v(id, date, time);
DELETE FROM dropped WHERE id = 1;
ALTER TABLE dropped DROP PARTITION FIELD time;
INSERT INTO dropped VALUES (3, 'd1', 't2');
ALTER TABLE dropped DROP COLUMN time;
SELECT * FROM dropped;
--> 2 | d1
--> 3 | d1
SELECT spec_id, record_count FROM db.dropped.files;
--> error ValidationException: Cannot partition by non-primitive source field: struct<1002: column_size: optional long (Total size on disk), 1003: value_count: optional long (Total count, including null and NaN), 1004: null_value_count: optional long (Null value count), 1005: nan_value_count: optional long (NaN value count), 1006: lower_bound: optional string (Lower bound), 1007: upper_bound: optional string (Upper bound)>
SELECT status, data_file.record_count FROM db.dropped.entries;
--> error ValidationException: Cannot partition by non-primitive source field: struct<1002: column_size: optional long (Total size on disk), 1003: value_count: optional long (Total count, including null and NaN), 1004: null_value_count: optional long (Null value count), 1005: nan_value_count: optional long (NaN value count), 1006: lower_bound: optional string (Lower bound), 1007: upper_bound: optional string (Upper bound)>
SELECT content, record_count FROM db.dropped.all_files;
--> error ValidationException: Cannot partition by non-primitive source field: struct<1002: column_size: optional long (Total size on disk), 1003: value_count: optional long (Total count, including null and NaN), 1004: null_value_count: optional long (Null value count), 1005: nan_value_count: optional long (NaN value count), 1006: lower_bound: optional string (Lower bound), 1007: upper_bound: optional string (Upper bound)>
SELECT spec_id, record_count FROM db.dropped.partitions;
--> 1 | 3
SELECT content, partition_spec_id FROM db.dropped.manifests;
--> 0 | 0
--> 0 | 1
--> 1 | 0
SELECT pos, spec_id FROM db.dropped.position_deletes;
--> error INTERNAL_ERROR
CALL system.rewrite_position_delete_files(table => 'db.dropped', options => map('rewrite-all', 'true'));
--> error NullPointerException: Cannot invoke "java.lang.Integer.intValue()" because the return value of "java.util.Map.get(Object)" is null
--> since 4.0: Spark reports an unexpected exception as INTERNAL_ERROR
--> error INTERNAL_ERROR
CALL system.rewrite_data_files(table => 'db.dropped', options => map('rewrite-all', 'true'));
--> 2 | 2 | <bytes> | 0 | 0
CALL system.rewrite_manifests('db.dropped');
--> error ValidationException: Cannot partition by non-primitive source field: struct<1002: column_size: optional long (Total size on disk), 1003: value_count: optional long (Total count, including null and NaN), 1004: null_value_count: optional long (Null value count), 1005: nan_value_count: optional long (NaN value count), 1006: lower_bound: optional string (Lower bound), 1007: upper_bound: optional string (Upper bound)>
SELECT * FROM dropped;
--> 2 | d1
--> 3 | d1
-- known issue: an insert after the drop brings deleted rows back (#19388)
CREATE TABLE resurrected (id INT, dep STRING, part INT) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.delete.granularity' = 'partition');
INSERT INTO resurrected SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'hr', 10), (2, 'hr', 10) AS v(id, dep, part);
INSERT INTO resurrected SELECT /*+ COALESCE(1) */ * FROM VALUES (3, 'hr', 10), (5, 'hr', 10) AS v(id, dep, part);
INSERT INTO resurrected VALUES (4, 'hr', 20);
DELETE FROM resurrected WHERE id IN (1, 3);
ALTER TABLE resurrected REPLACE PARTITION FIELD part WITH dep;
ALTER TABLE resurrected DROP COLUMN part;
SELECT * FROM resurrected;
--> 2 | hr
--> 4 | hr
--> 5 | hr
INSERT INTO resurrected VALUES (6, 'hr');
SELECT * FROM resurrected;
--> 1 | hr
--> 2 | hr
--> 3 | hr
--> 4 | hr
--> 5 | hr
--> 6 | hr
-- known issue: merge-on-read updates fail after the drop (#19117)
CREATE TABLE updated (id INT, p STRING, v INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
INSERT INTO updated VALUES (1, 'a', 10), (2, 'b', 20);
ALTER TABLE updated DROP PARTITION FIELD p;
ALTER TABLE updated DROP COLUMN p;
UPDATE updated SET v = v + 100 WHERE id = 1;
--> error IllegalArgumentException: Cannot find field 1000: p: optional unknown in struct<>
MERGE INTO updated t USING (SELECT 2 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 0;
--> error IllegalArgumentException: Cannot find field 1000: p: optional unknown in struct<>
SELECT * FROM updated;
--> 1 | 10
--> 2 | 20
ALTER TABLE updated SET TBLPROPERTIES ('write.update.mode' = 'copy-on-write');
UPDATE updated SET v = v + 100 WHERE id = 1;
SELECT * FROM updated;
--> 1 | 110
--> 2 | 20
-- known issue: time travel fails for the dropped source column (#19139)
CREATE TABLE history (id INT, p STRING, v INT) USING iceberg PARTITIONED BY (p);
INSERT INTO history VALUES (1, 'a', 10);
ALTER TABLE history CREATE TAG hist;
ALTER TABLE history DROP PARTITION FIELD p;
SELECT id, p, v FROM history VERSION AS OF 'hist';
--> 1 | a | 10
ALTER TABLE history DROP COLUMN p;
SELECT id, v FROM history VERSION AS OF 'hist';
--> 1 | 10
SELECT id, p, v FROM history VERSION AS OF 'hist';
--> error ClassCastException: class java.lang.String cannot be cast to class org.apache.spark.unsafe.types.UTF8String (java.lang.String is in module java.base of loader 'bootstrap'; org.apache.spark.unsafe.types.UTF8String is in unnamed module of loader 'app')

-- a renamed partition field
-- known issue: a dynamic overwrite keeps the old rows after a partition field is renamed (#19195)
CREATE TABLE renamed (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO renamed VALUES (1, 'a'), (2, 'b');
ALTER TABLE renamed REPLACE PARTITION FIELD p WITH p AS p_renamed;
SET spark.sql.sources.partitionOverwriteMode = dynamic;
--> spark.sql.sources.partitionOverwriteMode | dynamic
INSERT OVERWRITE renamed SELECT 9, 'a';
RESET spark.sql.sources.partitionOverwriteMode;
SELECT * FROM renamed;
--> 1 | a
--> 2 | b
--> 9 | a
-- known issue: compacting delete files drops live deletes after the name of a partition field is reused (#19286)
CREATE TABLE reused (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO reused SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 1), (3, 1) AS v(id, p);
DELETE FROM reused WHERE id IN (1, 2);
ALTER TABLE reused REPLACE PARTITION FIELD p WITH p AS p_old;
ALTER TABLE reused ADD PARTITION FIELD truncate(10, p) AS p;
SELECT * FROM reused;
--> 3 | 1
CALL system.rewrite_position_delete_files(table => 'db.reused', options => map('rewrite-all', 'true'));
--> 1 | 0 | <bytes> | <bytes>
SELECT * FROM reused;
--> 1 | 1
--> 2 | 1
--> 3 | 1

-- a partition field that is added back or conflicts with another name
-- known issue: a field that is added back after an upgrade to v2 breaks the table (#19270)
CREATE TABLE readded (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '1');
ALTER TABLE readded DROP PARTITION FIELD p;
ALTER TABLE readded SET TBLPROPERTIES ('format-version' = '2');
ALTER TABLE readded ADD PARTITION FIELD p;
SELECT * FROM readded;
--> error IllegalArgumentException: Multiple entries with same key: 1000=1000: p: optional int and 1000=1000: p_1000: optional int
-- known issue: names that differ only in case are accepted and break every read (#19284)
CREATE TABLE collided (id INT, v STRING) USING iceberg;
ALTER TABLE collided ADD PARTITION FIELD id AS K;
ALTER TABLE collided ADD PARTITION FIELD v AS k;
INSERT INTO collided VALUES (1, 'x');
SELECT * FROM collided;
--> error IllegalArgumentException: Cannot build lower case index: partition.K and partition.k collide
-- known issue: a field with the name of a column cannot be dropped by name (#19411)
CREATE TABLE shadowed (id INT) USING iceberg;
ALTER TABLE shadowed ADD PARTITION FIELD bucket(2, id) AS id;
ALTER TABLE shadowed DROP PARTITION FIELD id;
--> error IllegalArgumentException: Cannot find partition field to remove: ref(name="id")
ALTER TABLE shadowed DROP PARTITION FIELD bucket(2, id);

-- the partitions table
-- known issue: the partitions table is stale after a new partition field until a refresh (#19306)
CREATE TABLE stale (id INT, p INT) USING iceberg PARTITIONED BY (p);
INSERT INTO stale VALUES (1, 1);
SELECT partition FROM db.stale.partitions;
--> {1}
ALTER TABLE stale ADD PARTITION FIELD bucket(4, id) AS b;
INSERT INTO stale VALUES (2, 1);
SELECT partition FROM db.stale.partitions;
--> {1}
--> {1}
REFRESH TABLE stale;
SELECT partition FROM db.stale.partitions;
--> {1, 0}
--> {1, null}
-- known issue: NULL partitions of different specs are merged (#19140)
CREATE TABLE merged (id INT, p STRING, q STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO merged VALUES (1, NULL, 'old');
ALTER TABLE merged DROP PARTITION FIELD p;
ALTER TABLE merged ADD PARTITION FIELD q;
INSERT INTO merged VALUES (2, 'new', NULL);
SELECT spec_id, partition, record_count FROM db.merged.partitions;
--> 2 | {null, null} | 2
SELECT spec_id, partition, record_count FROM db.merged.files;
--> 0 | {null, null} | 1
--> 2 | {null, null} | 1
-- known issue: spec_id is 0 after the snapshot that added the files expires (#19409)
CREATE TABLE expired (id INT, cat STRING) USING iceberg PARTITIONED BY (cat);
INSERT INTO expired VALUES (1, 'a');
ALTER TABLE expired ADD PARTITION FIELD bucket(2, id) AS b;
INSERT INTO expired VALUES (2, 'b');
INSERT INTO expired VALUES (3, 'c');
CALL system.expire_snapshots(table => 'db.expired', retain_last => 1, older_than => TIMESTAMP '2100-01-01 00:00:00');
--> 0 | 0 | 0 | 0 | 2 | 0
SELECT partition.cat, spec_id FROM db.expired.files;
--> a | 0
--> b | 1
--> c | 1
SELECT partition.cat, spec_id FROM db.expired.partitions;
--> a | 0
--> b | 0
--> c | 1

-- maintenance across specs
-- known issue: delete files cannot be compacted after an unpartitioned table with NULL values gets partitioned (#19408)
CREATE TABLE mixed (id INT, p INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO mixed SELECT /*+ COALESCE(1) */ * FROM VALUES (1, NULL), (2, NULL) AS v(id, p);
DELETE FROM mixed WHERE id = 1;
ALTER TABLE mixed ADD PARTITION FIELD p;
INSERT INTO mixed SELECT /*+ COALESCE(1) */ * FROM VALUES (11, NULL), (12, NULL) AS v(id, p);
DELETE FROM mixed WHERE id = 11;
CALL system.rewrite_position_delete_files(table => 'db.mixed', options => map('rewrite-all', 'true'));
--> error IllegalArgumentException: All scan tasks of <uuid> are expected to have same spec id, but got 0,1
SELECT * FROM mixed;
--> 12 | null
--> 2 | null
-- a sorted table is rewritten into an older spec (#19407)
CREATE TABLE older_spec (id INT, a INT, b INT) USING iceberg PARTITIONED BY (b);
ALTER TABLE older_spec WRITE ORDERED BY id;
INSERT INTO older_spec SELECT CAST(id AS INT), 1, CAST(id % 3 AS INT) FROM range(1, 1001);
ALTER TABLE older_spec REPLACE PARTITION FIELD b WITH a;
CALL system.rewrite_data_files(table => 'db.older_spec', options => map('output-spec-id', '0', 'rewrite-all', 'true'));
--> 3 | 3 | <bytes> | 0 | 0
SELECT count(*), count(DISTINCT id) FROM older_spec;
--> 1000 | 1000
-- known issue: a sort order with a wider truncate than the partition spec fails the write (#19406)
CREATE TABLE wider_sort (id INT) USING iceberg PARTITIONED BY (truncate(5, id));
ALTER TABLE wider_sort WRITE ORDERED BY truncate(10, id);
INSERT INTO wider_sort SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (7), (2), (8), (3) AS v(id);
--> error IllegalStateException: Incoming records violate the writer assumption that records are clustered by spec and by partition within each spec. Either cluster the incoming records or switch to fanout writers.
SELECT * FROM wider_sort;
-- manifests are sorted by a nested partition field (#17425)
CREATE TABLE nested (s STRUCT<a: INT, b: INT>) USING iceberg PARTITIONED BY (s.a);
INSERT INTO nested VALUES (named_struct('a', 1, 'b', 2));
INSERT INTO nested VALUES (named_struct('a', 2, 'b', 2));
CALL system.rewrite_manifests(table => 'db.nested', sort_by => array('s.a'));
--> 2 | 1
-- incremental partition statistics after a partition field is dropped (#17915)
CREATE TABLE files.db.stats (id INT, a STRING, b STRING) USING iceberg PARTITIONED BY (a, b);
INSERT INTO files.db.stats VALUES (1, 'a1', 'b1'), (2, 'a2', 'b2');
CALL files.system.compute_partition_stats('db.stats');
--> ${tmp}/files/db/stats/metadata/partition-stats-<id>-<uuid>.parquet
ALTER TABLE files.db.stats DROP PARTITION FIELD a;
INSERT INTO files.db.stats VALUES (3, 'a1', 'b1'), (4, 'a2', 'b3');
LET stats = CALL files.system.compute_partition_stats('db.stats');
SELECT partition, spec_id, data_record_count, data_file_count FROM parquet.`${stats}`;
--> {a1, b1} | 0 | 1 | 1
--> {a2, b2} | 0 | 1 | 1
--> {null, b1} | 1 | 1 | 1
--> {null, b3} | 1 | 1 | 1
