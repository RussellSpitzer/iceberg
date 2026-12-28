-- Tables read and written by location instead of by name
CREATE NAMESPACE files.db;
CREATE TABLE files.db.t (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO files.db.t VALUES (1, 'a');
LET s1 = SELECT snapshot_id FROM files.db.t.snapshots;
JAVA save ${tmp}/files/db/t AS SELECT 2 AS id, 'b' AS p;
JAVA load ${tmp}/files/db/t;
--> 1 | a
--> 2 | b
JAVA load ${tmp}/files/db/t OPTIONS (versionAsOf=${s1});
--> 1 | a
JAVA load ${tmp}/files/db/missing;
--> error TABLE_OR_VIEW_NOT_FOUND
SELECT * FROM iceberg.`${tmp}/files/db/t`;
--> error UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY
SELECT record_count FROM iceberg.`${tmp}/files/db/t#files`;
--> error UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY
SELECT * FROM iceberg.`${tmp}/files/db/t#snapshot_id_${s1}`;
--> error UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY
INSERT INTO iceberg.`${tmp}/files/db/t` VALUES (3, 'c');
--> error TABLE_OR_VIEW_NOT_FOUND
DELETE FROM iceberg.`${tmp}/files/db/t` WHERE id = 1;
--> error UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY
REFRESH TABLE files.db.t;
SELECT * FROM files.db.t;
--> 1 | a
--> 2 | b
JAVA stream ${tmp}/files/db/t OPTIONS (to=files.db.t2, checkpoint=${tmp}/cp);
