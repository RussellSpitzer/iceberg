-- Incremental reads and change data capture
CREATE TABLE t (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '2');
INSERT INTO t VALUES (1, 'a'), (2, 'b');
LET s1 = SELECT snapshot_id FROM db.t.snapshots;
INSERT INTO t VALUES (3, 'c');
LET s2 = SELECT snapshot_id FROM db.t.refs WHERE name = 'main';
INSERT OVERWRITE t VALUES (1, 'a'), (2, 'changed');
SELECT id, data, _change_type, _change_ordinal FROM db.t.changes;
--> 1 | a | DELETE | 2
--> 1 | a | INSERT | 0
--> 1 | a | INSERT | 2
--> 2 | b | DELETE | 2
--> 2 | b | INSERT | 0
--> 2 | changed | INSERT | 2
--> 3 | c | DELETE | 2
--> 3 | c | INSERT | 1
CALL system.create_changelog_view(table => 'db.t', changelog_view => 'cdc');
--> cdc
SELECT id, data, _change_type, _change_ordinal FROM cdc;
--> 1 | a | INSERT | 0
--> 2 | b | DELETE | 2
--> 2 | b | INSERT | 0
--> 2 | changed | INSERT | 2
--> 3 | c | DELETE | 2
--> 3 | c | INSERT | 1
CALL system.create_changelog_view(table => 'db.t', changelog_view => 'cdc_updates', identifier_columns => array('id'), compute_updates => true);
--> cdc_updates
SELECT id, data, _change_type, _change_ordinal FROM cdc_updates;
--> 1 | a | INSERT | 0
--> 2 | b | INSERT | 0
--> 2 | b | UPDATE_BEFORE | 2
--> 2 | changed | UPDATE_AFTER | 2
--> 3 | c | DELETE | 2
--> 3 | c | INSERT | 1
CALL system.create_changelog_view(table => 'db.t', changelog_view => 'cdc_net', net_changes => true);
--> cdc_net
SELECT id, data, _change_type FROM cdc_net;
--> 1 | a | INSERT
--> 2 | changed | INSERT
CALL system.create_changelog_view(table => 'db.t', changelog_view => 'cdc_range', options => map('start-snapshot-id', '${s1}', 'end-snapshot-id', '${s2}'));
--> cdc_range
SELECT id, data, _change_type FROM cdc_range;
--> 3 | c | INSERT
CALL system.create_changelog_view(table => 'db.t', compute_updates => true);
--> error IllegalArgumentException: Cannot compute the update images because identifier columns are not set
JAVA load validation.db.t OPTIONS (start-snapshot-id=${s1}, end-snapshot-id=${s2});
--> 3 | c
JAVA load validation.db.t.changes OPTIONS (start-snapshot-id=${s2});
--> 1 | a | DELETE | 0 | <id>
--> 1 | a | INSERT | 0 | <id>
--> 2 | b | DELETE | 0 | <id>
--> 2 | changed | INSERT | 0 | <id>
--> 3 | c | DELETE | 0 | <id>
JAVA load validation.db.t OPTIONS (end-snapshot-id=${s2});
--> error IllegalArgumentException: Cannot set only end-snapshot-id for incremental scans. Please, set start-snapshot-id too.
--> since 4.1: The Iceberg 4.1 module reworded the message
--> error IllegalArgumentException: Cannot set only `end-snapshot-id` for incremental scans. Please, set `start-snapshot-id` too.
SELECT * FROM t CHANGES FROM VERSION 1 TO VERSION 2;
--> error PARSE_SYNTAX_ERROR
--> since 4.2: Spark added the CHANGES clause, which Iceberg does not implement yet
--> error UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE
DELETE FROM t WHERE id = 1;
CREATE TABLE mor (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO mor SELECT /*+ COALESCE(1) */ id FROM range(3);
DELETE FROM mor WHERE id = 1;
SELECT * FROM db.mor.changes;
--> error UnsupportedOperationException: Delete files are currently not supported in changelog scans
