-- Queries that read a table several times or join on partitions, from bugs reported by users
-- scans that Spark could mistake for each other
-- known issue: before Spark 4.2, scans are compared by hash code, and these filters have the same one, so both read the same rows (#18556)
CREATE TABLE letters (id INT, data STRING) USING iceberg PARTITIONED BY (data);
INSERT INTO letters VALUES (1, 'Aa'), (2, 'BB'), (3, 'BB');
SELECT data, count(*) FROM letters WHERE data = 'Aa' GROUP BY data;
--> Aa | 1
SELECT data, count(*) FROM letters WHERE data = 'BB' GROUP BY data;
--> BB | 2
SELECT data, count(*) FROM letters WHERE data = 'Aa' GROUP BY data UNION ALL SELECT data, count(*) FROM letters WHERE data = 'BB' GROUP BY data;
--> Aa | 1
--> Aa | 1
--> since 4.2: The Iceberg 4.2 module compares the scans themselves
--> Aa | 1
--> BB | 2
-- filters that only Spark can evaluate, on partition values
CREATE TABLE parts (id INT, p STRING) USING iceberg PARTITIONED BY (p);
INSERT INTO parts VALUES (1, 'a'), (2, 'b'), (3, 'b');
SELECT p, count(*) FROM parts WHERE upper(p) = 'A' GROUP BY p UNION ALL SELECT p, count(*) FROM parts WHERE upper(p) = 'B' GROUP BY p;
--> a | 1
--> b | 2
EXPLAIN SELECT id FROM parts WHERE upper(p) = 'A';
--> Project < Filter < ColumnarToRow < BatchScan[p IS NOT NULL]
-- two snapshots and two branches in one query
ALTER TABLE parts CREATE BRANCH other;
INSERT INTO parts VALUES (4, 'c');
SELECT 'main', count(*) FROM parts GROUP BY 1 UNION ALL SELECT 'other', count(*) FROM db.parts.branch_other GROUP BY 1;
--> main | 4
--> other | 3
-- a self join after an update in the same session
SELECT a.id, b.p FROM parts a JOIN parts b ON a.id = b.id WHERE a.p = 'b';
--> 2 | b
--> 3 | b

-- joins on partitions
SET spark.sql.autoBroadcastJoinThreshold = -1;
--> spark.sql.autoBroadcastJoinThreshold | -1
SET spark.sql.sources.v2.bucketing.enabled = true;
--> spark.sql.sources.v2.bucketing.enabled | true
SET spark.sql.sources.v2.bucketing.pushPartValues.enabled = true;
--> spark.sql.sources.v2.bucketing.pushPartValues.enabled | true
SET spark.sql.requireAllClusterKeysForCoPartition = false;
--> spark.sql.requireAllClusterKeysForCoPartition | false
SET `spark.sql.iceberg.planning.preserve-data-grouping` = true;
--> spark.sql.iceberg.planning.preserve-data-grouping | true
-- buckets of a string next to another partition column (#15349)
CREATE TABLE users (day STRING, user STRING, v INT) USING iceberg PARTITIONED BY (day, bucket(4, user));
CREATE TABLE user_updates (day STRING, user STRING, v INT) USING iceberg PARTITIONED BY (day, bucket(4, user));
INSERT INTO users VALUES ('d1', 'x', 1), ('d1', 'y', 2), ('d2', 'z', 3);
INSERT INTO user_updates VALUES ('d1', 'x', 10), ('d2', 'w', 40);
SELECT u.user, s.v FROM users u JOIN user_updates s ON u.day = s.day AND u.user = s.user;
--> x | 10
MERGE INTO users t USING user_updates s ON t.day = s.day AND t.user = s.user WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM users;
--> d1 | x | 10
--> d1 | y | 2
--> d2 | w | 40
--> d2 | z | 3
-- three tables (#15119, #10450)
CREATE TABLE one (id INT, v INT) USING iceberg PARTITIONED BY (bucket(4, id));
CREATE TABLE two (id INT, v INT) USING iceberg PARTITIONED BY (bucket(4, id));
CREATE TABLE three (id INT, v INT) USING iceberg PARTITIONED BY (bucket(4, id));
INSERT INTO one SELECT CAST(id AS INT), 1 FROM range(8);
INSERT INTO two SELECT CAST(id AS INT), 2 FROM range(5);
INSERT INTO three SELECT CAST(id AS INT), 3 FROM range(2, 8);
SELECT one.id, two.v, three.v FROM one LEFT JOIN two ON one.id = two.id LEFT JOIN three ON one.id = three.id;
--> 0 | 2 | null
--> 1 | 2 | null
--> 2 | 2 | 3
--> 3 | 2 | 3
--> 4 | 2 | 3
--> 5 | null | 3
--> 6 | null | 3
--> 7 | null | 3
-- partition fields in another order after a change (#13530), and another number of buckets (#15610)
CREATE TABLE reordered (id INT, a INT, b STRING) USING iceberg PARTITIONED BY (a, b);
CREATE TABLE ordered (id INT, a INT, b STRING) USING iceberg PARTITIONED BY (b, a);
INSERT INTO reordered VALUES (1, 1, 'x');
ALTER TABLE reordered DROP PARTITION FIELD a;
ALTER TABLE reordered DROP PARTITION FIELD b;
ALTER TABLE reordered ADD PARTITION FIELD b;
ALTER TABLE reordered ADD PARTITION FIELD a;
INSERT INTO reordered VALUES (2, 2, 'y');
INSERT INTO ordered VALUES (10, 1, 'x'), (20, 2, 'y');
SELECT r.id, o.id FROM reordered r JOIN ordered o ON r.a = o.a AND r.b = o.b;
--> 1 | 10
--> 2 | 20
ALTER TABLE two REPLACE PARTITION FIELD bucket(4, id) WITH bucket(8, id);
INSERT INTO two SELECT CAST(id AS INT), 22 FROM range(5, 7);
SELECT one.id, two.v FROM one JOIN two ON one.id = two.id;
--> 0 | 2
--> 1 | 2
--> 2 | 2
--> 3 | 2
--> 4 | 2
--> 5 | 22
--> 6 | 22
