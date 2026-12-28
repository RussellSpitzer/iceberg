-- Procedures that move the current snapshot
CREATE TABLE t (id INT) USING iceberg;
INSERT INTO t VALUES (1);
LET s1 = SELECT snapshot_id FROM db.t.snapshots;
LET ts1 = SELECT CAST(committed_at + INTERVAL 1 MILLISECOND AS STRING) FROM db.t.snapshots;
SELECT count(*) FROM (SELECT java_method('java.lang.Thread', 'sleep', 5L));
--> 1
INSERT INTO t VALUES (2);
LET s2 = SELECT snapshot_id FROM db.t.refs WHERE name = 'main';
CALL system.rollback_to_snapshot('db.t', ${s1});
--> <id> | <id>
SELECT * FROM t;
--> 1
CALL system.set_current_snapshot('db.t', ${s2});
--> <id> | <id>
SELECT * FROM t;
--> 1
--> 2
CALL system.rollback_to_snapshot(snapshot_id => ${s1}, table => 'db.t');
--> <id> | <id>
CALL system.rollback_to_snapshot('db.t', ${s2});
--> error ValidationException: Cannot roll back to snapshot, not an ancestor of the current state: <id>
CALL system.set_current_snapshot(table => 'db.t', snapshot_id => ${s2});
--> <id> | <id>
CALL system.set_current_snapshot('db.t');
--> error IllegalArgumentException: Either snapshot_id or ref must be provided, not both
CALL system.rollback_to_timestamp('db.t', TIMESTAMP '${ts1}');
--> <id> | <id>
SELECT * FROM t;
--> 1
CALL system.ancestors_of('db.t');
--> <id> | <ms>
SELECT made_current_at IS NOT NULL, is_current_ancestor FROM db.t.history;
--> true | false
--> true | false
--> true | false
--> true | true
--> true | true
--> true | true
--> true | true
SELECT count(*) FROM db.t.metadata_log_entries;
--> 8
CALL validation.system.rollback_to_timestamp(table => 'db.t', timestamp => TIMESTAMP '1980-01-01');
--> error IllegalArgumentException: Cannot roll back, no valid snapshot older than: 315532800000
CALL system.rollback_to_snapshot('', 1);
--> error IllegalArgumentException: Cannot handle an empty identifier for parameter 'table'
CALL system.rollback_to_snapshot();
--> error AnalysisException: Missing required parameters: [table,snapshot_id]
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error REQUIRED_PARAMETER_NOT_FOUND
DESCRIBE PROCEDURE system.rollback_to_snapshot;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.1: Spark added SHOW PROCEDURES and DESCRIBE PROCEDURE
--> Description: RollbackToSnapshotProcedure
--> Procedure:   rollback_to_snapshot
SHOW PROCEDURES;
--> error PARSE_SYNTAX_ERROR
--> since 4.1: Spark added SHOW PROCEDURES and DESCRIBE PROCEDURE
