-- Partition fields, write order and identifier fields set through the SQL extensions
CREATE TABLE t (id INT NOT NULL, data STRING, ts TIMESTAMP) USING iceberg;
INSERT INTO t VALUES (1, 'aa', TIMESTAMP '2024-01-01 10:00:00');
ALTER TABLE t ADD PARTITION FIELD bucket(4, id) AS shard;
INSERT INTO t VALUES (2, 'bb', TIMESTAMP '2024-01-02 10:00:00');
ALTER TABLE t REPLACE PARTITION FIELD shard WITH days(ts);
ALTER TABLE t ADD PARTITION FIELD truncate(1, data);
INSERT INTO t VALUES (3, 'cc', TIMESTAMP '2024-01-03 10:00:00');
SELECT spec_id, partition, record_count FROM db.t.files;
--> 0 | {null, null, null} | 1
--> 1 | {0, null, null} | 1
--> 3 | {null, 2024-01-03, c} | 1
SELECT spec_id, record_count, file_count FROM db.t.partitions;
--> 0 | 1 | 1
--> 1 | 1 | 1
--> 3 | 1 | 1
SELECT * FROM t WHERE ts >= TIMESTAMP '2024-01-02 00:00:00';
--> 2 | bb | 2024-01-02T10:00:00Z
--> 3 | cc | 2024-01-03T10:00:00Z
ALTER TABLE t DROP PARTITION FIELD truncate(1, data);
ALTER TABLE t DROP PARTITION FIELD missing;
--> error IllegalArgumentException: Cannot find partition field to remove: missing
ALTER TABLE t ADD PARTITION FIELD days(ts);
--> error IllegalArgumentException: Cannot add duplicate partition field null=day(ref(name="ts")), conflicts with 1001: ts_day: day(3)
DESCRIBE t;
--> |  |
--> # Partitioning |  |
--> Part 0 | days(ts) |
--> data | string | null
--> id | int | null
--> ts | timestamp | null
DELETE FROM t WHERE ts < TIMESTAMP '2024-01-02 00:00:00';
SELECT id FROM t;
--> 2
--> 3

ALTER TABLE t WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY bucket(2, id) DESC NULLS FIRST, data;
SHOW TBLPROPERTIES t ('sort-order');
--> sort-order | bucket(2, id) DESC NULLS FIRST, data ASC NULLS FIRST
SHOW TBLPROPERTIES t ('write.distribution-mode');
--> write.distribution-mode | hash
ALTER TABLE t WRITE ORDERED BY id;
SHOW TBLPROPERTIES t ('sort-order');
--> sort-order | id ASC NULLS FIRST
SHOW TBLPROPERTIES t ('write.distribution-mode');
--> write.distribution-mode | range
ALTER TABLE t WRITE UNORDERED;
SHOW TBLPROPERTIES t ('write.distribution-mode');
--> write.distribution-mode | none
ALTER TABLE t SET IDENTIFIER FIELDS id;
SHOW TBLPROPERTIES t ('identifier-fields');
--> identifier-fields | [id]
ALTER TABLE t SET IDENTIFIER FIELDS data;
--> error IllegalArgumentException: Cannot add field data as an identifier field: not a required field
ALTER TABLE t DROP COLUMN id;
--> error IllegalArgumentException: Cannot delete identifier field 1: id: required int. To force deletion, also call setIdentifierFields to update identifier fields.
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP IDENTIFIER FIELDS id;
SHOW TBLPROPERTIES t ('identifier-fields');
--> identifier-fields | Table validation.db.t does not have property: identifier-fields
