-- Files that other engines write: equality deletes and Avro enums
CREATE TABLE t (id INT, data STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
INSERT INTO t SELECT /*+ COALESCE(1) */ id, IF(id = 5, NULL, concat('d', id % 3)) FROM range(10);
JAVA deleteWhereEqual t OPTIONS (name=id, column=id, value=4);
SELECT * FROM t;
--> 0 | d0
--> 1 | d1
--> 2 | d2
--> 3 | d0
--> 5 | null
--> 6 | d0
--> 7 | d1
--> 8 | d2
--> 9 | d0
JAVA deleteWhereEqual t OPTIONS (name=data, column=data, value=d0);
JAVA deleteWhereEqual t OPTIONS (name=null, column=data);
SELECT * FROM t;
--> 1 | d1
--> 2 | d2
--> 7 | d1
--> 8 | d2
SELECT id, _pos, _deleted FROM t;
--> 0 | 0 | true
--> 1 | 1 | false
--> 2 | 2 | false
--> 3 | 3 | true
--> 4 | 4 | true
--> 5 | 5 | true
--> 6 | 6 | true
--> 7 | 7 | false
--> 8 | 8 | false
--> 9 | 9 | true
SELECT count(*), max(id) FROM t;
--> 4 | 8
SELECT id FROM t WHERE data = 'd1';
--> 1
--> 7
JAVA metrics t AS SELECT * FROM t;
--> 5 other metrics are 0
--> scan.equalityDeleteFiles=3
--> scan.indexedDeleteFiles=3
--> scan.numDeletes=6
--> scan.numOutputRows=4
--> scan.numSplits=1
--> scan.resultDataFiles=1
--> scan.resultDeleteFiles=3
--> scan.scannedDataManifests=1
--> scan.scannedDeleteManifests=3
--> scan.totalDataManifest=1
--> scan.totalDeleteManifests=3
--> since 4.1: The Iceberg 4.1 module reports the scan duration
--> 5 other metrics are 0
--> scan.equalityDeleteFiles=3
--> scan.indexedDeleteFiles=3
--> scan.numDeletes=6
--> scan.numOutputRows=4
--> scan.numSplits=1
--> scan.resultDataFiles=1
--> scan.resultDeleteFiles=3
--> scan.scanDuration is set
--> scan.scannedDataManifests=1
--> scan.scannedDeleteManifests=3
--> scan.totalDataManifest=1
--> scan.totalDeleteManifests=3
-- later rows are not deleted
INSERT INTO t VALUES (4, 'd0');
SELECT * FROM t;
--> 1 | d1
--> 2 | d2
--> 4 | d0
--> 7 | d1
--> 8 | d2
-- together with position deletes
DELETE FROM t WHERE id = 1;
SELECT id, _deleted FROM t;
--> 0 | true
--> 1 | true
--> 2 | false
--> 3 | true
--> 4 | false
--> 4 | true
--> 5 | true
--> 6 | true
--> 7 | false
--> 8 | false
--> 9 | true
SET `spark.sql.iceberg.vectorization.enabled` = false;
--> spark.sql.iceberg.vectorization.enabled | false
SELECT id, _deleted FROM t;
--> 0 | true
--> 1 | true
--> 2 | false
--> 3 | true
--> 4 | false
--> 4 | true
--> 5 | true
--> 6 | true
--> 7 | false
--> 8 | false
--> 9 | true
RESET `spark.sql.iceberg.vectorization.enabled`;
SELECT content, record_count, equality_ids FROM db.t.delete_files;
--> 1 | 1 | null
--> 2 | 1 | [1]
--> 2 | 1 | [2]
--> 2 | 1 | [2]
UPDATE t SET data = 'updated' WHERE id = 7;
MERGE INTO t USING (SELECT explode(array(0, 2)) AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = 'merged' WHEN NOT MATCHED THEN INSERT (id, data) VALUES (s.id, 'inserted');
SELECT * FROM t;
--> 0 | inserted
--> 2 | merged
--> 4 | d0
--> 7 | updated
--> 8 | d2
CALL system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'));
--> 2 | 1 | <bytes> | 0 | 0
SELECT * FROM t;
--> 0 | inserted
--> 2 | merged
--> 4 | d0
--> 7 | updated
--> 8 | d2
SELECT count(*) FROM db.t.delete_files;
--> 0
CREATE TABLE enums (symbol STRING) USING iceberg;
JAVA appendAvroEnums enums;
SELECT * FROM enums;
--> A
--> B
--> null
SELECT * FROM enums WHERE symbol = 'B';
--> B
