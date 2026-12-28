-- Statements and calls that projects on GitHub use with Iceberg tables and no other case covers
CREATE TABLE orders (id INT, customer STRING, amount INT, day DATE) USING iceberg PARTITIONED BY (day);
INSERT INTO orders VALUES (1, 'a', 10, DATE '2026-01-01'), (2, 'b', 20, DATE '2026-01-01'), (3, 'a', 30, DATE '2026-01-02'), (4, 'c', 5, DATE '2026-01-03');
CREATE TABLE customers (customer STRING, country STRING) USING iceberg;
INSERT INTO customers VALUES ('a', 'de'), ('b', 'us');

-- queries
SELECT id, sum(amount) OVER (PARTITION BY customer ORDER BY id), row_number() OVER (ORDER BY amount DESC) FROM orders;
--> 1 | 10 | 3
--> 2 | 20 | 2
--> 3 | 40 | 1
--> 4 | 5 | 4
SELECT * FROM (SELECT customer, day, amount FROM orders) PIVOT (sum(amount) FOR day IN (DATE '2026-01-01', DATE '2026-01-02'));
--> a | 10 | 30
--> b | 20 | null
--> c | null | null
SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.customer = o.customer);
--> 1
--> 2
--> 3
SELECT id FROM orders WHERE customer NOT IN (SELECT customer FROM customers);
--> 4
SELECT customer, sum(amount) FROM orders GROUP BY ROLLUP (customer);
--> a | 40
--> b | 20
--> c | 5
--> null | 65
SELECT count(*) FROM orders TABLESAMPLE (100 PERCENT);
--> 4
SELECT id FROM orders ORDER BY id LIMIT 1 OFFSET 2;
--> 3
SELECT /*+ BROADCAST(c) */ o.id, c.country FROM orders o LEFT JOIN customers c USING (customer);
--> 1 | de
--> 2 | us
--> 3 | de
--> 4 | null
SELECT day FROM orders WHERE day > (SELECT min(day) FROM orders);
--> 2026-01-02
--> 2026-01-03
SHOW PARTITIONS orders;
--> error INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED
SHOW COLUMNS IN orders;
--> error NOT_SUPPORTED_COMMAND_FOR_V2_TABLE
--> since 4.0: Spark supports SHOW COLUMNS for v2 tables
--> amount
--> customer
--> day
--> id
ANALYZE TABLE customers COMPUTE STATISTICS;
--> error NOT_SUPPORTED_COMMAND_FOR_V2_TABLE
ANALYZE TABLE customers COMPUTE STATISTICS FOR ALL COLUMNS;
--> error NOT_SUPPORTED_COMMAND_FOR_V2_TABLE

-- writes
WITH latest AS (SELECT customer, max(day) AS day FROM orders GROUP BY customer) INSERT INTO customers SELECT customer, 'new' FROM latest WHERE customer = 'c';
INSERT INTO customers (country, customer) VALUES ('fr', 'd');
UPDATE customers SET country = (SELECT max(country) FROM customers) WHERE customer = 'd';
DELETE FROM customers WHERE customer NOT IN (SELECT customer FROM orders);
MERGE INTO customers t USING (SELECT customer, country FROM (SELECT *, row_number() OVER (PARTITION BY customer ORDER BY country) AS rn FROM VALUES ('a', 'x'), ('a', 'y'), ('e', 'z') AS v(customer, country)) WHERE rn = 1) s ON t.customer = s.customer WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM customers;
--> a | x
--> b | us
--> c | new
--> e | z
-- a MERGE with a non-deterministic value (#14585)
MERGE INTO customers t USING (SELECT 'f' AS customer) s ON t.customer = s.customer WHEN NOT MATCHED THEN INSERT (customer, country) VALUES (s.customer, left(uuid(), 0));
-- merge conditions with IS NOT DISTINCT FROM and a filter on the target partition (#16451)
CREATE TEMPORARY VIEW updates AS SELECT * FROM VALUES (1, 'a', 11, DATE '2026-01-01'), (9, NULL, 90, DATE '2026-01-01') AS v(id, customer, amount, day);
MERGE INTO orders t USING updates s ON t.id IS NOT DISTINCT FROM s.id AND t.customer IS NOT DISTINCT FROM s.customer AND t.day BETWEEN DATE '2026-01-01' AND DATE '2026-01-01' WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM orders WHERE day = DATE '2026-01-01';
--> 1 | a | 11 | 2026-01-01
--> 2 | b | 20 | 2026-01-01
--> 9 | null | 90 | 2026-01-01

-- dynamic SQL and parameters (#16625)
SELECT count(*) FROM IDENTIFIER('db.orders');
--> 5
SELECT count(*) FROM IDENTIFIER('validation.db.' || 'orders');
--> 5
EXECUTE IMMEDIATE 'SELECT id FROM orders WHERE id = ?' USING 3;
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark added EXECUTE IMMEDIATE
--> 3
EXECUTE IMMEDIATE 'INSERT INTO customers VALUES (:c, :d)' USING 'g' AS c, 'at' AS d;
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark added EXECUTE IMMEDIATE
JAVA parameters sql OPTIONS (1=3) AS SELECT id, customer FROM orders WHERE id = ?;
--> 3 | a
JAVA parameters sql OPTIONS (id=2, customer=b) AS SELECT id FROM orders WHERE id = :id AND customer = :customer;
--> 2
JAVA parameters sql OPTIONS (id=4) AS DELETE FROM orders WHERE id = :id;
JAVA parameters sql OPTIONS (id=9) AS MERGE INTO orders t USING (SELECT :id AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE;
JAVA parameters sql OPTIONS (name=dev) AS CALL system.rewrite_data_files(table => 'db.orders', where => 'customer = "a"');
--> 0 | 0 | <bytes> | 0 | 0
SELECT id FROM orders;
--> 1
--> 2
--> 3

-- the catalog API
JAVA catalog validation.db.orders;
--> column: amount int, partition false
--> column: customer string, partition false
--> column: day date, partition true
--> column: id int, partition false
--> exists: true
--> type: MANAGED
JAVA catalog db.orders;
--> column: amount int, partition false
--> column: customer string, partition false
--> column: day date, partition true
--> column: id int, partition false
--> exists: true
--> type: MANAGED
JAVA catalog validation.db.missing;
--> exists: false

-- streams with foreachBatch
CREATE TABLE files.db.changes (id INT, v STRING) USING iceberg;
INSERT INTO files.db.changes VALUES (1, 'one');
INSERT INTO files.db.changes VALUES (2, 'two');
INSERT INTO files.db.changes VALUES (1, 'uno');
CREATE TABLE files.db.target (id INT, v STRING) USING iceberg;
JAVA foreachBatch files.db.changes OPTIONS (to=files.db.target, checkpoint=${tmp}/foreach);
-- a stream has its own session, so this one can keep its cached table until a refresh
REFRESH TABLE files.db.target;
SELECT * FROM files.db.target;
--> 1 | uno
--> 2 | two
SELECT operation FROM files.db.target.snapshots;
--> append
--> append
--> overwrite

-- DataFrames that are defined before the table changes
CREATE TABLE moving (id INT) USING iceberg;
INSERT INTO moving VALUES (1);
JAVA define before AS SELECT * FROM moving;
JAVA define pinned AS SELECT * FROM moving;
JAVA collect pinned;
--> 1
INSERT INTO moving VALUES (2);
JAVA collect before;
--> 1
--> 2
JAVA collect pinned;
--> 1
JAVA define joined AS SELECT a.id, b.id FROM moving a JOIN moving b ON a.id = b.id;
ALTER TABLE moving ADD COLUMN v STRING;
JAVA collect joined;
--> 1 | 1
--> 2 | 2
JAVA define dropped AS SELECT id FROM moving;
DROP TABLE moving;
CREATE TABLE moving (id INT) USING iceberg;
INSERT INTO moving VALUES (3);
JAVA collect joined;
--> 1 | 1
--> 2 | 2
JAVA collect dropped;
--> 1
--> 2
--> since 4.1: Spark checks that a table did not change since a DataFrame was defined
--> error INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.TABLE_ID_MISMATCH
JAVA define widened AS SELECT id FROM moving;
ALTER TABLE moving ALTER COLUMN id TYPE BIGINT;
JAVA collect widened;
--> error IllegalArgumentException: Cannot project long to incompatible type: IntegerType
--> since 4.1: Spark checks that a table did not change since a DataFrame was defined
--> error INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH
-- two snapshots of a table in one session (#15741)
CREATE TABLE snapshots (id INT) USING iceberg;
INSERT INTO snapshots VALUES (1);
LET first = SELECT snapshot_id FROM db.snapshots.snapshots;
INSERT INTO snapshots VALUES (2);
JAVA define first AS SELECT * FROM snapshots VERSION AS OF ${first};
JAVA define second AS SELECT * FROM snapshots;
JAVA collect second;
--> 1
--> 2
JAVA collect first;
--> 1
SELECT * FROM snapshots VERSION AS OF ${first} EXCEPT SELECT * FROM snapshots;
SELECT count(*) FROM (SELECT * FROM snapshots VERSION AS OF ${first} UNION ALL SELECT * FROM snapshots);
--> 3

-- known issue: a view over VALUES that follows schema changes cannot be read from the session catalog since Spark 4.0 (#17288)
CREATE VIEW constants (c1, c2) AS VALUES (1, 2);
SELECT * FROM constants;
--> 1 | 2
CREATE VIEW evolving (c1, c2) WITH SCHEMA EVOLUTION AS VALUES (1, 2);
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark added WITH SCHEMA EVOLUTION for views
SELECT * FROM evolving;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added WITH SCHEMA EVOLUTION for views
--> 1 | 2
CREATE VIEW spark_catalog.default.evolving (c1, c2) WITH SCHEMA EVOLUTION AS VALUES (1, 2);
--> error PARSE_SYNTAX_ERROR
--> since 4.0: Spark added WITH SCHEMA EVOLUTION for views
SELECT * FROM spark_catalog.default.evolving;
--> error TABLE_OR_VIEW_NOT_FOUND
--> since 4.0: Spark added WITH SCHEMA EVOLUTION for views
--> error INCOMPATIBLE_VIEW_SCHEMA_CHANGE
DROP VIEW spark_catalog.default.evolving;
--> error VIEW_NOT_FOUND
--> since 4.0: Spark added WITH SCHEMA EVOLUTION for views

-- maintenance options
CREATE TABLE files.db.busy (id INT, a INT, b INT) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled' = 'true', 'write.metadata.previous-versions-max' = '2');
INSERT INTO files.db.busy VALUES (1, 1, 1);
INSERT INTO files.db.busy VALUES (2, 2, 2);
INSERT INTO files.db.busy VALUES (3, 3, 3);
INSERT INTO files.db.busy VALUES (4, 4, 4);
SELECT count(*) FROM files.db.busy.metadata_log_entries;
--> 3
CALL files.system.rewrite_data_files(table => 'db.busy', strategy => 'sort', sort_order => 'zorder(a, b)', where => 'id < 3', options => map('min-input-files', '1', 'rewrite-all', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
CALL files.system.rewrite_data_files(table => 'db.busy', options => map('partial-progress.enabled', 'true', 'partial-progress.max-commits', '2', 'max-concurrent-file-group-rewrites', '2', 'rewrite-job-order', 'bytes-asc', 'min-input-files', '1', 'rewrite-all', 'true', 'delete-file-threshold', '1', 'max-file-group-size-bytes', '1073741824'));
--> 3 | 1 | <bytes> | 0 | 0
CALL files.system.expire_snapshots(table => 'db.busy', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1, stream_results => true, max_concurrent_deletes => 2);
--> 5 | 0 | 0 | 7 | 5 | 0
CALL files.system.remove_orphan_files(table => 'db.busy', older_than => TIMESTAMP '2020-01-01 00:00:00', dry_run => true, stream_results => true);
SELECT * FROM files.db.busy;
--> 1 | 1 | 1
--> 2 | 2 | 2
--> 3 | 3 | 3
--> 4 | 4 | 4
