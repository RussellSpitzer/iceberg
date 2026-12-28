-- Commands against a REST catalog, and the requests that each of them sends to the server
CREATE NAMESPACE rest.db;
SHOW NAMESPACES IN rest;
--> db
JAVA requests rest;
--> GET /config x1
--> GET /namespaces{pageToken=} x1
--> HEAD /namespaces/db x1
--> POST /namespaces x1
--> since 4.2: Spark creates a namespace without checking for it first
--> GET /config x1
--> GET /namespaces{pageToken=} x1
--> POST /namespaces x1
CREATE TABLE rest.db.t (id INT, data STRING) USING iceberg PARTITIONED BY (truncate(1, data));
JAVA requests rest;
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> POST /namespaces/db/tables x1
--> since 4.1: Spark reads the default collation of the namespace several times for each new table
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> POST /namespaces/db/tables x1
INSERT INTO rest.db.t VALUES (1, 'a'), (2, 'b'), (3, 'c');
JAVA requests rest;
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
SELECT * FROM rest.db.t;
--> 1 | a
--> 2 | b
--> 3 | c
JAVA requests rest;
SELECT count(*) FROM rest.db.t.files;
--> 3
JAVA requests rest;
--> GET /namespaces/db%1Ft/tables/files{snapshots=all} x1
--> GET /namespaces/db/tables/t{snapshots=all} x1
UPDATE rest.db.t SET data = 'z' WHERE id = 2;
JAVA requests rest;
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
DELETE FROM rest.db.t WHERE id = 3;
JAVA requests rest;
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
MERGE INTO rest.db.t USING (SELECT 1 AS id, 'm' AS data) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
JAVA requests rest;
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
INSERT OVERWRITE rest.db.t VALUES (9, 'o');
JAVA requests rest;
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
ALTER TABLE rest.db.t ADD COLUMN extra INT;
JAVA requests rest;
--> GET /namespaces/db/tables/t x2
--> POST /namespaces/db/tables/t x1
ALTER TABLE rest.db.t SET TBLPROPERTIES ('k' = 'v');
JAVA requests rest;
--> GET /namespaces/db/tables/t x2
--> POST /namespaces/db/tables/t x1
ALTER TABLE rest.db.t CREATE BRANCH dev;
JAVA requests rest;
--> GET /namespaces/db/tables/t x2
--> POST /namespaces/db/tables/t x1
INSERT INTO rest.db.t.branch_dev VALUES (10, 'dev', 1);
JAVA requests rest;
--> GET /namespaces/db%1Ft/tables/branch_dev{snapshots=all} x1
--> GET /namespaces/db/tables/t x1
--> POST /namespaces/db/tables/t x1
SELECT * FROM rest.db.t VERSION AS OF 'dev';
--> 10 | dev | 1
--> 9 | o | null
JAVA requests rest;
CREATE TABLE rest.db.copy USING iceberg AS SELECT * FROM rest.db.t;
JAVA requests rest;
--> GET /namespaces/db/tables/copy{snapshots=all} x1
--> POST /namespaces/db/tables x1
--> POST /namespaces/db/tables/copy x1
--> since 4.2: Spark reads the default collation of the namespace for CREATE TABLE AS SELECT too
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/copy{snapshots=all} x1
--> POST /namespaces/db/tables x1
--> POST /namespaces/db/tables/copy x1
CREATE OR REPLACE TABLE rest.db.copy USING iceberg AS SELECT 1 AS one;
JAVA requests rest;
--> GET /namespaces/db/tables/copy x1
--> GET /namespaces/db/tables/copy{snapshots=all} x2
--> HEAD /namespaces/db/views/copy x1
--> POST /namespaces/db/tables/copy x1
--> since 4.2: Spark reads the default collation of the namespace for CREATE TABLE AS SELECT too
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/copy x1
--> GET /namespaces/db/tables/copy{snapshots=all} x2
--> HEAD /namespaces/db/views/copy x1
--> POST /namespaces/db/tables/copy x1
SELECT * FROM rest.db.copy;
--> 1
JAVA requests rest;
--> GET /namespaces/db/tables/copy{snapshots=all} x1
-- a failed query must not leave a table behind
CREATE TABLE rest.db.failed USING iceberg AS SELECT CAST(raise_error('stop') AS INT) AS c;
--> error RuntimeException: stop
--> since 4.0: Spark reports raise_error with the condition USER_RAISED_EXCEPTION
--> error USER_RAISED_EXCEPTION
JAVA requests rest;
--> GET /namespaces/db/tables/failed{snapshots=all} x1
--> POST /namespaces/db/tables x1
--> since 4.2: Spark reads the default collation of the namespace for CREATE TABLE AS SELECT too
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/failed{snapshots=all} x1
--> POST /namespaces/db/tables x1
SHOW TABLES IN rest.db;
--> db | copy | false
--> db | t | false
JAVA requests rest;
--> GET /namespaces/db/tables{pageToken=} x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables{pageToken=} x1
--> GET /namespaces/db/views{pageToken=} x2
ALTER TABLE rest.db.copy RENAME TO db.renamed;
JAVA requests rest;
--> POST /tables/rename x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/views/copy x1
--> POST /tables/rename x1
CALL rest.system.rewrite_data_files('db.t');
--> 0 | 0 | <bytes> | 0 | 0
JAVA requests rest;
CALL rest.system.expire_snapshots(table => 'db.t', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1);
--> 5 | 0 | 0 | 6 | 4 | 0
JAVA requests rest;
--> GET /namespaces/db/tables/t x3
--> POST /namespaces/db/tables/t x1
DESCRIBE TABLE rest.db.missing;
--> error TABLE_OR_VIEW_NOT_FOUND
JAVA requests rest;
--> GET /namespaces/db/tables/missing{snapshots=all} x1
--> GET /namespaces/db/views/missing x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/missing{snapshots=all} x1
--> GET /namespaces/db/views/missing x3
CREATE TABLE rest.db.t (id INT) USING iceberg;
--> error TABLE_OR_VIEW_ALREADY_EXISTS
JAVA requests rest;
--> since 4.1: Spark reads the default collation of the namespace several times for each new table
--> GET /namespaces/db x7
DROP TABLE rest.db.renamed;
JAVA requests rest;
--> DELETE /namespaces/db/tables/renamed x1
--> GET /namespaces/db/tables/renamed{snapshots=all} x1
-- by default Spark deletes the files itself and does not ask the server to purge
DROP TABLE rest.db.t PURGE;
JAVA requests rest;
--> DELETE /namespaces/db/tables/t x1
DROP NAMESPACE rest.db;
JAVA requests rest;
--> DELETE /namespaces/db x1
--> HEAD /namespaces/db x1
-- the catalog can leave the purge to the server
SET `spark.sql.catalog.purging` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.purging | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.purging.catalog-impl` = org.apache.iceberg.spark.validation.MockRestCatalog;
--> spark.sql.catalog.purging.catalog-impl | org.apache.iceberg.spark.validation.MockRestCatalog
SET `spark.sql.catalog.purging.uri` = ${tmp}/purging;
--> spark.sql.catalog.purging.uri | ${tmp}/purging
SET `spark.sql.catalog.purging.rest-catalog-purge` = true;
--> spark.sql.catalog.purging.rest-catalog-purge | true
CREATE NAMESPACE purging.db;
CREATE TABLE purging.db.t (id INT) USING iceberg;
JAVA requests rest;
--> GET /config x1
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> HEAD /namespaces/db x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
--> since 4.1: Spark reads the default collation of the namespace several times for each new table
--> GET /config x1
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> HEAD /namespaces/db x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
--> since 4.2: Spark creates a namespace without checking for it first
--> GET /config x1
--> GET /namespaces/db x7
--> GET /namespaces/db/tables/t{snapshots=all} x1
--> POST /namespaces x1
--> POST /namespaces/db/tables x1
DROP TABLE purging.db.t PURGE;
JAVA requests rest;
--> DELETE /namespaces/db/tables/t{purgeRequested=true} x1
