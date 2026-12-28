-- Maintenance through the Java actions API
CREATE NAMESPACE files.db;
CREATE TABLE files.db.t (id INT, data STRING) USING iceberg;
INSERT INTO files.db.t VALUES (1, 'a');
INSERT INTO files.db.t VALUES (2, 'b');
INSERT INTO files.db.t VALUES (3, 'c');
JAVA action rewriteDataFiles OPTIONS (table=files.db.t);
--> 3
JAVA action sortDataFiles OPTIONS (table=files.db.t);
--> 1
JAVA action expireSnapshots OPTIONS (table=files.db.t);
--> 4
SELECT * FROM files.db.t;
--> 1 | a
--> 2 | b
--> 3 | c
JAVA action deleteReachableFiles OPTIONS (table=files.db.t);
--> 1
