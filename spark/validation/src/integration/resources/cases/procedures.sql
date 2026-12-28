-- Procedure arguments and results
CREATE TABLE t (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO t VALUES (1, 'a');
INSERT INTO t VALUES (2, 'a');
INSERT INTO t VALUES (3, 'a');
CALL system.rewrite_manifests('db.t');
--> 3 | 1
CALL system.rewrite_manifests(table => 'db.t', use_caching => false);
--> 0 | 0
SELECT id FROM t;
--> 1
--> 2
--> 3
CALL system.rewrite_data_files(table => 'db.t', where => 'p = "none"');
--> 0 | 0 | <bytes> | 0 | 0
CALL system.set_current_snapshot(table => 'db.t', ref => 'main');
--> <id> | <id>
CALL system.missing('db.t');
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error FAILED_TO_LOAD_ROUTINE
CALL system.rewrite_manifests();
--> error AnalysisException: Missing required parameters: [table]
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error REQUIRED_PARAMETER_NOT_FOUND
CALL system.rewrite_manifests('db.t', table => 'db.t');
--> error AnalysisException: Named and positional arguments cannot be mixed
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED
CALL system.rewrite_manifests(table => 'db.t', tAbLe => 'db.t');
--> error AnalysisException: Could not build name to arg map: Duplicate procedure argument: table
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error UNRECOGNIZED_PARAMETER_NAME
--> since 4.1: Spark compares argument names without case
--> error DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE
CALL system.rewrite_manifests(unknown => 'db.t');
--> error AnalysisException: Could not build name to arg map: Unknown argument: unknown
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error UNRECOGNIZED_PARAMETER_NAME
CALL system.rewrite_manifests(table => 'db.missing');
--> error TABLE_OR_VIEW_NOT_FOUND
CALL system.rollback_to_snapshot('db.t', 'abc');
--> error AnalysisException: Wrong arg type for snapshot_id: cannot cast StringType to LongType
--> since 4.0: Spark has its own CALL statement, which resolves procedures and arguments instead of the Iceberg extensions
--> error CAST_INVALID_INPUT
CALL system.rollback_to_snapshot('db.t', 1);
--> error ValidationException: Cannot roll back to unknown snapshot id: 1
CALL SyStEm.RewRite_Manifests('db.t');
--> 0 | 0
