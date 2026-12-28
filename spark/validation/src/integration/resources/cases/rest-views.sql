-- Views in a REST catalog, and which view a table was loaded for
CREATE NAMESPACE rest.db;
CREATE TABLE rest.db.t (id INT, data STRING) USING iceberg;
INSERT INTO rest.db.t VALUES (1, 'a'), (2, 'b');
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
CREATE VIEW rest.db.inner_view AS SELECT id FROM rest.db.t;
JAVA requests rest;
--> POST /namespaces/db/views x1
CREATE VIEW rest.db.outer_view AS SELECT id + 1 AS next FROM rest.db.inner_view;
JAVA requests rest;
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/t x1
--> POST /namespaces/db/views x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> POST /namespaces/db/views x1
SELECT * FROM rest.db.inner_view;
--> 1
--> 2
JAVA requests rest;
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/t x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
SELECT * FROM rest.db.outer_view;
--> 2
--> 3
JAVA requests rest;
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/outer_view x1
--> GET /namespaces/db/views/t x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/outer_view x1
SHOW VIEWS IN rest.db;
--> db | inner_view | false
--> db | outer_view | false
JAVA requests rest;
--> GET /namespaces/db/views{pageToken=} x1
ALTER VIEW rest.db.inner_view SET TBLPROPERTIES ('k' = 'v');
JAVA requests rest;
--> GET /namespaces/db/views/inner_view x4
--> POST /namespaces/db/views/inner_view x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/views/inner_view x4
--> HEAD /namespaces/db/views/inner_view x1
--> POST /namespaces/db/views/inner_view x1
CREATE OR REPLACE VIEW rest.db.inner_view AS SELECT id * 10 AS id FROM rest.db.t;
JAVA requests rest;
--> GET /namespaces/db/views/inner_view x1
--> POST /namespaces/db/views/inner_view x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/views/inner_view x3
--> HEAD /namespaces/db/tables/inner_view x1
--> POST /namespaces/db/views/inner_view x2
SELECT * FROM rest.db.outer_view;
--> 11
--> 21
JAVA requests rest;
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/outer_view x1
--> GET /namespaces/db/views/t x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> GET /namespaces/db/views/outer_view x1
-- the names of the views are only sent when this is enabled
SET `spark.sql.iceberg.referenced-by.enabled` = true;
--> spark.sql.iceberg.referenced-by.enabled | true
REFRESH TABLE rest.db.t;
JAVA requests rest;
SELECT * FROM rest.db.inner_view;
--> 10
--> 20
JAVA requests rest;
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Finner_view, snapshots=all} x1
--> GET /namespaces/db/views/inner_view x1
--> since 4.1: Spark reloads tables before it runs a query, to see their newest version
--> GET /namespaces/db/tables/inner_view{snapshots=all} x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Finner_view, snapshots=all} x2
--> GET /namespaces/db/views/inner_view x1
SELECT * FROM rest.db.outer_view;
--> 11
--> 21
JAVA requests rest;
--> GET /namespaces/db/tables/inner_view{referenced-by=db%1Fouter_view, snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Fouter_view,db%1Finner_view, snapshots=all} x1
--> GET /namespaces/db/views/inner_view{referenced-by=db%1Fouter_view} x1
--> GET /namespaces/db/views/outer_view x1
--> since 4.1: Spark reloads tables before it runs a query, to see their newest version
--> GET /namespaces/db/tables/inner_view{referenced-by=db%1Fouter_view, snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Fouter_view,db%1Finner_view, snapshots=all} x2
--> GET /namespaces/db/views/inner_view{referenced-by=db%1Fouter_view} x1
--> GET /namespaces/db/views/outer_view x1
SELECT * FROM rest.db.t;
--> 1 | a
--> 2 | b
JAVA requests rest;
--> GET /namespaces/db/tables/t{snapshots=all} x1
INSERT INTO rest.db.t SELECT next, 'v' FROM rest.db.outer_view;
JAVA requests rest;
--> GET /namespaces/db/tables/inner_view{referenced-by=db%1Fouter_view, snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/tables/t x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Fouter_view,db%1Finner_view, snapshots=all} x1
--> GET /namespaces/db/views/inner_view{referenced-by=db%1Fouter_view} x1
--> GET /namespaces/db/views/outer_view x1
--> POST /namespaces/db/tables/t x1
--> since 4.1: Spark reloads tables before it runs a query, to see their newest version
--> GET /namespaces/db/tables/inner_view{referenced-by=db%1Fouter_view, snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/tables/t x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Fouter_view,db%1Finner_view, snapshots=all} x2
--> GET /namespaces/db/views/inner_view{referenced-by=db%1Fouter_view} x1
--> GET /namespaces/db/views/outer_view x1
--> POST /namespaces/db/tables/t x1
ALTER VIEW rest.db.outer_view RENAME TO rest.db.renamed_view;
JAVA requests rest;
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/views/outer_view x1
--> POST /views/rename x1
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> GET /namespaces/db/tables/inner_view{referenced-by=db%1Fouter_view, snapshots=all} x1
--> GET /namespaces/db/tables/outer_view{snapshots=all} x1
--> GET /namespaces/db/tables/t{referenced-by=db%1Fouter_view,db%1Finner_view, snapshots=all} x2
--> GET /namespaces/db/views/inner_view{referenced-by=db%1Fouter_view} x1
--> GET /namespaces/db/views/outer_view x2
--> POST /views/rename x1
DROP VIEW rest.db.renamed_view;
JAVA requests rest;
--> DELETE /namespaces/db/views/renamed_view x1
SELECT * FROM rest.db.renamed_view;
--> error TABLE_OR_VIEW_NOT_FOUND
JAVA requests rest;
--> GET /namespaces/db/tables/renamed_view{snapshots=all} x1
--> GET /namespaces/db/views/renamed_view x1
