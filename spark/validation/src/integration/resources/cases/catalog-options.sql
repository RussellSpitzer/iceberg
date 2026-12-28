-- Catalog settings: cache expiration, Hadoop overrides and names that the catalog maps
CREATE NAMESPACE files.db;
CREATE TABLE files.db.t (id INT) USING iceberg;
INSERT INTO files.db.t VALUES (1);
SET `spark.sql.catalog.expiring` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.expiring | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.expiring.type` = hadoop;
--> spark.sql.catalog.expiring.type | hadoop
SET `spark.sql.catalog.expiring.warehouse` = ${tmp}/files;
--> spark.sql.catalog.expiring.warehouse | ${tmp}/files
SET `spark.sql.catalog.expiring.cache.expiration-interval-ms` = 1000;
--> spark.sql.catalog.expiring.cache.expiration-interval-ms | 1000
SET `spark.sql.catalog.uncached` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.uncached | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.uncached.type` = hadoop;
--> spark.sql.catalog.uncached.type | hadoop
SET `spark.sql.catalog.uncached.warehouse` = ${tmp}/files;
--> spark.sql.catalog.uncached.warehouse | ${tmp}/files
SET `spark.sql.catalog.uncached.cache-enabled` = false;
--> spark.sql.catalog.uncached.cache-enabled | false
SELECT * FROM files.db.t;
--> 1
SELECT * FROM expiring.db.t;
--> 1
SELECT * FROM uncached.db.t;
--> 1
INSERT INTO uncached.db.t VALUES (2);
-- a cached table stays at its snapshot until it expires or is refreshed
SELECT * FROM files.db.t;
--> 1
SELECT * FROM uncached.db.t;
--> 1
--> 2
JAVA sleep 3000;
SELECT * FROM expiring.db.t;
--> 1
--> 2
REFRESH TABLE files.db.t;
SELECT * FROM files.db.t;
--> 1
--> 2
SET `spark.sql.catalog.invalid` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.invalid | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.invalid.type` = hadoop;
--> spark.sql.catalog.invalid.type | hadoop
SET `spark.sql.catalog.invalid.warehouse` = ${tmp}/files;
--> spark.sql.catalog.invalid.warehouse | ${tmp}/files
SET `spark.sql.catalog.invalid.cache.expiration-interval-ms` = 0;
--> spark.sql.catalog.invalid.cache.expiration-interval-ms | 0
SELECT * FROM invalid.db.t;
--> 1
--> 2
-- a file system that does not exist shows that the override reaches the tables of this catalog only
SET `spark.sql.catalog.overridden` = org.apache.iceberg.spark.SparkCatalog;
--> spark.sql.catalog.overridden | org.apache.iceberg.spark.SparkCatalog
SET `spark.sql.catalog.overridden.type` = hadoop;
--> spark.sql.catalog.overridden.type | hadoop
SET `spark.sql.catalog.overridden.warehouse` = ${tmp}/files;
--> spark.sql.catalog.overridden.warehouse | ${tmp}/files
SET `spark.sql.catalog.overridden.hadoop.fs.file.impl` = org.example.MissingFileSystem;
--> spark.sql.catalog.overridden.hadoop.fs.file.impl | org.example.MissingFileSystem
SET `spark.sql.catalog.overridden.hadoop.fs.file.impl.disable.cache` = true;
--> spark.sql.catalog.overridden.hadoop.fs.file.impl.disable.cache | true
SELECT * FROM overridden.db.t;
--> error ClassNotFoundException: Class org.example.MissingFileSystem not found
SELECT * FROM files.db.t;
--> 1
--> 2
-- names that the catalog maps to other names
SET `spark.sql.catalog.mapped` = org.apache.iceberg.spark.validation.MappedSparkCatalog;
--> spark.sql.catalog.mapped | org.apache.iceberg.spark.validation.MappedSparkCatalog
SET `spark.sql.catalog.mapped.catalog-impl` = org.apache.iceberg.spark.validation.MockRestCatalog;
--> spark.sql.catalog.mapped.catalog-impl | org.apache.iceberg.spark.validation.MockRestCatalog
SET `spark.sql.catalog.mapped.uri` = ${tmp};
--> spark.sql.catalog.mapped.uri | ${tmp}
CREATE NAMESPACE mapped.db;
CREATE TABLE mapped.db.t (id INT) USING iceberg;
INSERT INTO mapped.db.t VALUES (1);
SELECT * FROM mapped.db.t;
--> 1
UPDATE mapped.db.t SET id = 2;
CREATE VIEW mapped.db.v AS SELECT id + 1 AS id FROM mapped.db.t;
SELECT * FROM mapped.db.v;
--> 3
SHOW TABLES IN rest.db;
--> db | mapped_t | false
--> since 4.2: Spark lists views with the tables
--> db | mapped_t | false
--> db | mapped_v | false
SHOW VIEWS IN rest.db;
--> db | mapped_v | false
SELECT * FROM rest.db.mapped_t;
--> 2
-- replacing, altering and renaming a view refreshes the cached view
CREATE VIEW rest.db.v AS SELECT 1 AS id;
SELECT * FROM rest.db.v;
--> 1
CREATE OR REPLACE VIEW rest.db.v TBLPROPERTIES ('a' = '1') AS SELECT 2 AS id;
SELECT * FROM rest.db.v;
--> 2
SHOW TBLPROPERTIES rest.db.v ('a');
--> a | 1
CREATE OR REPLACE VIEW rest.db.v TBLPROPERTIES ('b' = '1') AS SELECT 3 AS id;
SHOW TBLPROPERTIES rest.db.v ('a');
--> a | 1
--> since 4.2: The Iceberg 4.2 module drops the properties that a replaced view does not repeat
--> a | View rest.db.v does not have property: a
ALTER VIEW rest.db.v SET TBLPROPERTIES ('b' = '2');
SHOW TBLPROPERTIES rest.db.v ('b');
--> b | 2
ALTER VIEW rest.db.v RENAME TO db.renamed;
SELECT * FROM rest.db.renamed;
--> 3
SELECT * FROM rest.db.v;
--> error TABLE_OR_VIEW_NOT_FOUND
