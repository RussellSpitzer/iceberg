-- Namespaces and catalog switching
CREATE NAMESPACE ns COMMENT 'a namespace' WITH PROPERTIES ('p' = 'v');
CREATE NAMESPACE ns;
--> error SCHEMA_ALREADY_EXISTS
CREATE NAMESPACE IF NOT EXISTS ns;
CREATE NAMESPACE ns.child;
SHOW NAMESPACES;
--> db
--> ns
SHOW NAMESPACES IN ns;
--> ns.child
DESCRIBE NAMESPACE EXTENDED ns;
--> Catalog Name | validation
--> Comment | a namespace
--> Namespace Name | ns
--> Owner | <user>
--> Properties | ((p,v))
ALTER NAMESPACE ns SET PROPERTIES ('p' = 'v2');
DESCRIBE NAMESPACE EXTENDED ns;
--> Catalog Name | validation
--> Comment | a namespace
--> Namespace Name | ns
--> Owner | <user>
--> Properties | ((p,v2))
CREATE TABLE ns.child.t (id INT) USING iceberg;
SHOW TABLES IN ns.child;
--> ns.child | t | false
DROP NAMESPACE ns.child;
--> error NamespaceNotEmptyException: Namespace ns.child is not empty. Contains 1 table(s).
DROP TABLE ns.child.t;
DROP NAMESPACE ns.child;
DROP NAMESPACE ns CASCADE;
DROP NAMESPACE IF EXISTS ns;
SELECT current_catalog(), current_schema();
--> validation | db
USE files;
CREATE NAMESPACE other;
USE other;
SELECT current_catalog(), current_schema();
--> files | other
CREATE TABLE t (id INT) USING iceberg;
SELECT * FROM files.other.t;
SELECT * FROM validation.other.t;
--> error TABLE_OR_VIEW_NOT_FOUND
