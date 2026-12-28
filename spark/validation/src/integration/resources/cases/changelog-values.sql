-- Changelogs with types and columns that break the comparison of rows, from bugs reported by users
-- known issue: the default view fails for a table with identifier fields and a map (#19412)
CREATE TABLE maps (id INT NOT NULL, m MAP<STRING, STRING>) USING iceberg;
ALTER TABLE maps SET IDENTIFIER FIELDS id;
INSERT INTO maps VALUES (1, map('k', 'x'));
CALL system.create_changelog_view(table => 'db.maps');
--> error DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
CALL system.create_changelog_view(table => 'db.maps', compute_updates => true);
--> `maps_changes`
SELECT id, m, _change_type FROM maps_changes;
--> 1 | {k=x} | INSERT
-- known issue: unchanged rows are reported as updates when a map has binary values (#19307)
CREATE TABLE binary_map (id INT, v STRING, m MAP<STRING, BINARY>) USING iceberg;
INSERT INTO binary_map SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a', map('k', X'01')), (2, 'b', map('k', X'02')) AS x(id, v, m);
UPDATE binary_map SET v = 'bb' WHERE id = 2;
CALL system.create_changelog_view(table => 'db.binary_map', identifier_columns => array('id'));
--> `binary_map_changes`
SELECT id, v, _change_type FROM binary_map_changes WHERE _change_ordinal = 1;
--> 1 | a | UPDATE_AFTER
--> 1 | a | UPDATE_BEFORE
--> 2 | b | UPDATE_BEFORE
--> 2 | bb | UPDATE_AFTER
-- binary values cancel each other in net changes (#18211)
CREATE TABLE binary_value (id INT, data BINARY) USING iceberg;
INSERT INTO binary_value VALUES (1, X'01');
DELETE FROM binary_value WHERE id = 1;
INSERT INTO binary_value VALUES (1, X'02');
CALL system.create_changelog_view(table => 'db.binary_value', net_changes => true);
--> `binary_value_changes`
SELECT id, hex(data), _change_type FROM binary_value_changes;
--> 1 | 02 | INSERT
-- net changes after a MERGE (#14851)
CREATE TABLE merged (id INT, name STRING) USING iceberg;
MERGE INTO merged t USING (SELECT * FROM VALUES (1, 'Alice'), (2, 'Bob') AS v(id, name)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
MERGE INTO merged t USING (SELECT * FROM VALUES (1, 'David'), (5, 'Eve') AS v(id, name)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
CALL system.create_changelog_view(table => 'db.merged', net_changes => true);
--> `merged_changes`
SELECT id, name, _change_type, _change_ordinal FROM merged_changes;
--> 1 | David | INSERT | 1
--> 2 | Bob | INSERT | 1
--> 5 | Eve | INSERT | 1
-- known issue: selecting only some of the changelog columns returns values of other columns (#19192)
CREATE TABLE projected (id INT, data STRING) USING iceberg;
INSERT INTO projected VALUES (1, 'a');
SELECT id, _change_type, _change_ordinal, _commit_snapshot_id FROM db.projected.changes;
--> 1 | INSERT | 0 | <id>
SELECT id, _change_ordinal FROM db.projected.changes;
--> error ClassCastException: class org.apache.spark.unsafe.types.UTF8String cannot be cast to class java.lang.Integer (org.apache.spark.unsafe.types.UTF8String is in unnamed module of loader 'app'; java.lang.Integer is in module java.base of loader 'bootstrap')
SELECT id, _change_type, _commit_snapshot_id FROM db.projected.changes;
--> error ClassCastException: class java.lang.Integer cannot be cast to class java.lang.Long (java.lang.Integer and java.lang.Long are in module java.base of loader 'bootstrap')
SELECT id, _commit_snapshot_id FROM db.projected.changes;
--> error ClassCastException: class org.apache.spark.unsafe.types.UTF8String cannot be cast to class java.lang.Long (org.apache.spark.unsafe.types.UTF8String is in unnamed module of loader 'app'; java.lang.Long is in module java.base of loader 'bootstrap')
SELECT id, _change_type FROM db.projected.changes;
--> 1 | INSERT
-- known issue: views over different time ranges are treated as the same scan (#19193)
CALL system.create_changelog_view(table => 'db.projected', changelog_view => 'before', options => map('start-timestamp', '1735689600000', 'end-timestamp', '1767225600000'));
--> before
CALL system.create_changelog_view(table => 'db.projected', changelog_view => 'after', options => map('start-timestamp', '1767225600000'));
--> after
SELECT count(*) FROM before;
--> 0
SELECT count(*) FROM after;
--> 1
SELECT count_if(w = 1), count_if(w = 2) FROM (SELECT 1 AS w FROM before UNION ALL SELECT 2 AS w FROM after);
--> 0 | 0
