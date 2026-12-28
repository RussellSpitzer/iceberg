-- Cached tables, temporary views and repeated references see the right data
CREATE TABLE t (id INT) USING iceberg;
INSERT INTO t VALUES (1);
CREATE TEMPORARY VIEW tmp AS SELECT * FROM t;
CACHE TABLE t;
SELECT * FROM t;
--> 1
INSERT INTO t VALUES (2);
SELECT * FROM t;
--> 1
--> 2
SELECT * FROM tmp;
--> 1
--> 2
DELETE FROM t WHERE id = 1;
SELECT * FROM t;
--> 2
UNCACHE TABLE t;
REFRESH TABLE t;
SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id;
--> 2 | 2
ALTER TABLE t ADD COLUMN extra INT;
SELECT * FROM tmp;
--> 2
INSERT INTO t SELECT id + 1, 7 FROM t;
SELECT * FROM t;
--> 2 | null
--> 3 | 7
ALTER TABLE t DROP COLUMN extra;
SELECT * FROM tmp;
--> 2
--> 3
DROP TABLE t;
CREATE TABLE t (id INT) USING iceberg;
SELECT * FROM t;
SELECT * FROM tmp;
