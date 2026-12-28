-- Encrypted tables with a key service in this JVM. Encrypted Parquet files start with PARE and
-- other encrypted files with AGS1, so a plain file would show here.
CREATE NAMESPACE rest.db;
CREATE TABLE rest.db.t (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '3', 'encryption.key-id' = 'master');
INSERT INTO rest.db.t VALUES (1, 'a'), (2, 'b'), (3, 'c');
SELECT * FROM rest.db.t;
--> 1 | a
--> 2 | b
--> 3 | c
JAVA fileHeaders rest.db.t;
--> content 0: PARE
--> manifest list: AGS1
--> manifest: AGS1
INSERT INTO rest.db.t VALUES (4, 'd');
DELETE FROM rest.db.t WHERE id = 1;
UPDATE rest.db.t SET data = 'u' WHERE id = 2;
MERGE INTO rest.db.t USING (SELECT explode(array(3, 5)) AS id, 'm' AS data) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM rest.db.t;
--> 2 | u
--> 3 | m
--> 4 | d
--> 5 | m
JAVA fileHeaders rest.db.t;
--> content 0: PARE
--> manifest list: AGS1
--> manifest: AGS1
ALTER TABLE rest.db.t SET TBLPROPERTIES ('write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read');
INSERT INTO rest.db.t VALUES (6, 'e'), (7, 'f'), (8, 'g');
DELETE FROM rest.db.t WHERE id = 6;
UPDATE rest.db.t SET data = 'v' WHERE id = 7;
SELECT * FROM rest.db.t;
--> 2 | u
--> 3 | m
--> 4 | d
--> 5 | m
--> 7 | v
--> 8 | g
SELECT id, _pos FROM rest.db.t WHERE id > 6;
--> 7 | 0
--> 8 | 1
JAVA fileHeaders rest.db.t;
--> content 0: PARE
--> content 1: AGS1
--> manifest list: AGS1
--> manifest: AGS1
CALL rest.system.create_changelog_view(table => 'db.t', changelog_view => 'changes');
--> changes
SELECT id, data, _change_type, _change_ordinal FROM changes;
--> error UnsupportedOperationException: Delete files are currently not supported in changelog scans
CREATE TABLE rest.db.copy USING iceberg TBLPROPERTIES ('format-version' = '3', 'encryption.key-id' = 'master') AS SELECT * FROM rest.db.t;
SELECT * FROM rest.db.copy;
--> 2 | u
--> 3 | m
--> 4 | d
--> 5 | m
--> 7 | v
--> 8 | g
JAVA fileHeaders rest.db.copy;
--> content 0: PARE
--> manifest list: AGS1
--> manifest: AGS1
CALL rest.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'));
--> 4 | 1 | <bytes> | 0 | 1
CALL rest.system.rewrite_manifests('db.t');
--> 5 | 1
SELECT * FROM rest.db.t;
--> 2 | u
--> 3 | m
--> 4 | d
--> 5 | m
--> 7 | v
--> 8 | g
JAVA fileHeaders rest.db.t;
--> content 0: PARE
--> content 1: AGS1
--> manifest list: AGS1
--> manifest: AGS1
CREATE TABLE rest.db.avro (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'encryption.key-id' = 'master', 'write.format.default' = 'avro');
INSERT INTO rest.db.avro VALUES (1);
SELECT * FROM rest.db.avro;
--> 1
JAVA fileHeaders rest.db.avro;
--> content 0: AGS1
--> manifest list: AGS1
--> manifest: AGS1
-- a table without a key stays plain, so the check above can fail
CREATE TABLE rest.db.plain (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3');
INSERT INTO rest.db.plain VALUES (1);
JAVA fileHeaders rest.db.plain;
--> content 0: PAR1
--> manifest list: Obj.
--> manifest: Obj.
CREATE TABLE rest.db.v2 (id INT) USING iceberg TBLPROPERTIES ('format-version' = '2', 'encryption.key-id' = 'master');
--> error IllegalArgumentException: Invalid properties for v2: [encryption.key-id]
CREATE TABLE rest.db.unknown_key (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'encryption.key-id' = 'other');
INSERT INTO rest.db.unknown_key VALUES (1);
--> error IllegalArgumentException: Unknown master key: other
ALTER TABLE rest.db.t UNSET TBLPROPERTIES ('encryption.key-id');
--> error IllegalArgumentException: Cannot remove key ID from an encrypted table
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
-- repairing metrics reads encrypted files
CALL rest.system.repair_table('db.t');
--> 0 | 0
JAVA fileHeaders rest.db.t;
--> content 0: PARE
--> content 1: AGS1
--> manifest list: AGS1
--> manifest: AGS1
