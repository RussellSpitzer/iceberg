-- View DDL, name resolution and errors
CREATE TABLE t (id INT, data STRING) USING iceberg;
INSERT INTO t VALUES (1, 'a'), (2, 'b');
CREATE VIEW v AS SELECT id, data FROM t WHERE id > 1;
SELECT * FROM v;
--> 2 | b
CREATE VIEW v AS SELECT 1 AS x;
--> error VIEW_ALREADY_EXISTS
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> error TABLE_OR_VIEW_ALREADY_EXISTS
CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS x;
CREATE OR REPLACE VIEW v (num COMMENT 'the number', txt) COMMENT 'a view' TBLPROPERTIES ('k' = 'v') AS SELECT id, data FROM t;
DESCRIBE v;
--> num | int | the number
--> txt | string |
SHOW VIEWS;
--> db | v | false
SHOW TBLPROPERTIES v ('k');
--> k | v
ALTER VIEW v SET TBLPROPERTIES ('k' = 'v2');
SHOW TBLPROPERTIES v ('k');
--> k | v2
ALTER VIEW v RENAME TO v2;
SELECT num, txt FROM v2;
--> 1 | a
--> 2 | b
CREATE VIEW no_alias AS SELECT id + 1 FROM t;
--> since 4.2: Spark rejects permanent views with unnamed columns
--> error CREATE_PERMANENT_VIEW_WITHOUT_ALIAS
CREATE VIEW too_many (a, b, c) AS SELECT id, data FROM t;
--> error CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS
CREATE VIEW dup AS SELECT id, id FROM t;
--> error COLUMN_ALREADY_EXISTS
CREATE TEMPORARY VIEW tmp AS SELECT 1 AS id;
CREATE VIEW on_temp AS SELECT id FROM tmp;
--> error AnalysisException: Cannot create view validation.db.on_temp that references temporary view: [tmp]
--> since 4.0: Iceberg throws its own subclass of AnalysisException
--> error IcebergAnalysisException: Cannot create view validation.db.on_temp that references temporary view: [tmp]
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> error INVALID_TEMP_OBJ_REFERENCE
CREATE VIEW on_missing AS SELECT * FROM missing;
--> error TABLE_OR_VIEW_NOT_FOUND
CREATE VIEW star AS SELECT * FROM t;
ALTER TABLE t ADD COLUMN added INT;
SELECT * FROM star;
--> 1 | a
--> 2 | b
ALTER TABLE t DROP COLUMN data;
SELECT * FROM star;
--> error AnalysisException: Cannot read view star: expected query column `data` at position 1 but found `added`. Re-create the view by running CREATE OR REPLACE VIEW
--> since 4.0: Iceberg throws its own subclass of AnalysisException
--> error IcebergAnalysisException: Cannot read view star: expected query column `data` at position 1 but found `added`. Re-create the view by running CREATE OR REPLACE VIEW
--> since 4.2: Spark supports v2 views itself, which replaced most of the Iceberg view rules
--> error INCOMPATIBLE_VIEW_SCHEMA_CHANGE
DROP TABLE t;
SELECT * FROM v2;
--> error TABLE_OR_VIEW_NOT_FOUND
CREATE VIEW fn AS SELECT validation.system.bucket(4, 10) AS b;
SELECT * FROM fn;
--> 0
DROP VIEW v2;
DROP VIEW v2;
--> error VIEW_NOT_FOUND
DROP VIEW IF EXISTS v2;
SHOW VIEWS;
--> | tmp | true
--> db | fn | false
--> db | no_alias | false
--> db | star | false
--> since 4.2: Spark rejects permanent views with unnamed columns
--> | tmp | true
--> db | fn | false
--> db | star | false
