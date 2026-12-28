-- Iceberg tables in the session catalog, next to tables of other formats
USE spark_catalog.default;
CREATE TABLE sess_ice (id INT, data STRING) USING iceberg;
INSERT INTO sess_ice VALUES (1, 'a');
CREATE TABLE sess_pq (id INT, data STRING) USING parquet LOCATION '${tmp}/pq';
INSERT INTO sess_pq VALUES (1, 'b');
SELECT i.data, p.data FROM sess_ice i JOIN sess_pq p ON i.id = p.id;
--> a | b
SHOW TABLES;
--> default | registered | false
--> default | sess_ice | false
--> default | sess_pq | false
UPDATE sess_ice SET data = 'c' WHERE id = 1;
SELECT data FROM sess_ice;
--> c
UPDATE sess_pq SET data = 'c' WHERE id = 1;
--> error SparkUnsupportedOperationException: UPDATE TABLE is not supported temporarily.
--> since 4.1: Spark replaced the legacy error with UNSUPPORTED_FEATURE.TABLE_OPERATION
--> error UNSUPPORTED_FEATURE.TABLE_OPERATION
CREATE TABLE sess_ice (id INT) USING parquet;
--> error TABLE_OR_VIEW_ALREADY_EXISTS
CREATE VIEW sess_v1 AS SELECT * FROM sess_pq;
SELECT * FROM sess_v1;
--> 1 | b
CREATE VIEW sess_v2 AS SELECT data FROM sess_ice;
SELECT * FROM sess_v2;
--> c
CREATE TABLE sess_ctas USING iceberg AS SELECT * FROM sess_pq;
SELECT * FROM sess_ctas;
--> 1 | b
CALL spark_catalog.system.rewrite_manifests('default.sess_ice');
--> 2 | 1
SELECT system.bucket(4, 10);
--> error SCHEMA_NOT_FOUND
--> since 4.0: Spark reports a missing function instead of a missing schema
--> error ROUTINE_NOT_FOUND
--> since 4.2: Spark loads functions of the session catalog through the v2 catalog, so Iceberg functions resolve
--> 0
SELECT spark_catalog.system.bucket(4, 10);
--> error SCHEMA_NOT_FOUND
--> since 4.0: Spark reports a missing function instead of a missing schema
--> error ROUTINE_NOT_FOUND
--> since 4.2: Spark loads functions of the session catalog through the v2 catalog, so Iceberg functions resolve
--> 0
DROP VIEW IF EXISTS sess_v1;
DROP VIEW IF EXISTS sess_v2;
DROP TABLE sess_pq;
DROP TABLE sess_ice;
DROP TABLE sess_ctas;
SHOW TABLES;
--> default | registered | false
