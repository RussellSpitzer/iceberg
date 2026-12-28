-- Scans that the REST server plans
SET `spark.sql.catalog.planned` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.planned | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.planned.catalog-impl` = org.apache.iceberg.spark.validation.MockRestCatalog;
--> spark.sql.catalog.planned.catalog-impl | org.apache.iceberg.spark.validation.MockRestCatalog
SET `spark.sql.catalog.planned.uri` = ${tmp};
--> spark.sql.catalog.planned.uri | ${tmp}
SET `spark.sql.catalog.planned.scan-planning-mode` = server;
--> spark.sql.catalog.planned.scan-planning-mode | server
CREATE NAMESPACE planned.db;
CREATE TABLE planned.db.t (id INT, data STRING) USING iceberg PARTITIONED BY (data) TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read');
INSERT INTO planned.db.t VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, NULL);
JAVA requests rest;
--> GET /config x1
--> GET /namespaces/db/tables/t x1
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> HEAD /namespaces/db x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
--> POST /namespaces/db/tables/t x1
--> since 4.1: Spark reads the default collation of the namespace several times for each new table
--> GET /config x1
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/t x1
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> HEAD /namespaces/db x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
--> POST /namespaces/db/tables/t x1
--> since 4.2: Spark creates a namespace without checking for it first
--> GET /config x1
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/t x1
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
--> POST /namespaces/db/tables/t x1
SELECT * FROM planned.db.t;
--> 1 | a
--> 2 | a
--> 3 | b
--> 4 | null
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> POST /namespaces/db/tables/t/plan x1
--> POST /namespaces/db/tables/t/tasks x2
SELECT id FROM planned.db.t WHERE data = 'a' AND id > 1;
--> 2
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> POST /namespaces/db/tables/t/plan x1
SELECT count(*), max(id) FROM planned.db.t;
--> 4 | 4
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x2
--> POST /namespaces/db/tables/t/plan x2
--> POST /namespaces/db/tables/t/tasks x4
SELECT count(*) FROM planned.db.t WHERE data IS NULL;
--> 1
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> POST /namespaces/db/tables/t/plan x1
SELECT * FROM planned.db.t LIMIT 0;
JAVA requests rest;
DELETE FROM planned.db.t WHERE id = 1;
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x2
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t/plan x2
SELECT * FROM planned.db.t;
--> 2 | a
--> 3 | b
--> 4 | null
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> POST /namespaces/db/tables/t/plan x1
--> POST /namespaces/db/tables/t/tasks x2
UPDATE planned.db.t SET id = id + 10 WHERE data = 'b';
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t/plan x1
--> since 4.2: Spark filters files at runtime for merge-on-read operations too, not only for copy-on-write
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x2
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t/plan x2
MERGE INTO planned.db.t USING (SELECT 2 AS id, 'a' AS data) s ON t.id = s.id WHEN MATCHED THEN DELETE;
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t/plan x1
ALTER TABLE planned.db.t SET TBLPROPERTIES ('write.delete.mode' = 'copy-on-write');
INSERT INTO planned.db.t VALUES (5, 'c'), (6, 'c');
JAVA requests rest;
--> GET /namespaces/db/tables/t x3
--> POST /namespaces/db/tables/t x2
DELETE FROM planned.db.t WHERE id = 5;
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x3
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t/plan x3
SELECT * FROM planned.db.t;
--> 13 | b
--> 4 | null
--> 6 | c
SELECT * FROM planned.db.t t1 JOIN planned.db.t t2 ON t1.id = t2.id;
--> 13 | b | 13 | b
--> 4 | null | 4 | null
--> 6 | c | 6 | c
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x3
--> POST /namespaces/db/tables/t/plan x3
--> POST /namespaces/db/tables/t/tasks x12
SELECT partition.data, count(*) FROM planned.db.t.files GROUP BY partition.data;
--> a | 2
--> b | 3
--> c | 1
--> null | 1
LET snapshot = SELECT snapshot_id FROM planned.db.t.snapshots ORDER BY committed_at LIMIT 1;
JAVA requests rest;
--> GET /namespaces/db%1Ft/tables/files{snapshots=all} x1
--> GET /namespaces/db%1Ft/tables/snapshots{snapshots=all} x1
--> GET /namespaces/db/tables/t{snapshots=all} x2
SELECT * FROM planned.db.t VERSION AS OF ${snapshot};
--> 1 | a
--> 2 | a
--> 3 | b
--> 4 | null
JAVA requests rest;
--> DELETE /namespaces/db/tables/t/plan/{plan-id} x1
--> POST /namespaces/db/tables/t/plan x1
--> POST /namespaces/db/tables/t/tasks x2
CALL planned.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'));
--> 5 | 3 | <bytes> | 0 | 0
SELECT * FROM planned.db.t;
--> 13 | b
--> 4 | null
--> 6 | c
