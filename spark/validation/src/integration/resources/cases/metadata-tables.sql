-- Metadata tables and metadata columns
CREATE TABLE t (id INT, p STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version' = '3');
INSERT INTO t VALUES (1, 'a');
INSERT INTO t VALUES (2, 'b');
SELECT content, file_format, partition, record_count FROM db.t.files;
--> 0 | PARQUET | {a} | 1
--> 0 | PARQUET | {b} | 1
SELECT partition, record_count, file_count FROM db.t.partitions;
--> {a} | 1 | 1
--> {b} | 1 | 1
SELECT status, data_file.partition, readable_metrics.id.lower_bound FROM db.t.entries;
--> 1 | {a} | 1
--> 1 | {b} | 2
SELECT name, type FROM db.t.refs;
--> main | BRANCH
SELECT operation, summary['added-records'], summary['total-records'] FROM db.t.snapshots;
--> append | 1 | 1
--> append | 1 | 2
SELECT added_data_files_count, partition_summaries FROM db.t.manifests;
--> 1 | [{false, false, a, a}]
--> 1 | [{false, false, b, b}]
SELECT id, _partition, _pos, _spec_id, _deleted FROM t;
--> 1 | {a} | 0 | 0 | false
--> 2 | {b} | 0 | 0 | false
SELECT id, _row_id, _last_updated_sequence_number FROM t;
--> 1 | 0 | 1
--> 2 | 1 | 2
UPDATE t SET id = 20 WHERE id = 2;
SELECT id, _row_id, _last_updated_sequence_number FROM t;
--> 1 | 0 | 1
--> 20 | 1 | 3
DESCRIBE db.t.partitions;
--> equality_delete_file_count | int | Count of equality delete files
--> equality_delete_record_count | bigint | Count of records in equality delete files
--> file_count | int | Count of data files
--> last_updated_at | timestamp | Commit time of snapshot that last updated this partition
--> last_updated_snapshot_id | bigint | Id of snapshot that last updated this partition
--> partition | struct<p:string> | null
--> position_delete_file_count | int | Count of position delete files
--> position_delete_record_count | bigint | Count of records in position delete files
--> record_count | bigint | Count of records in data files
--> spec_id | int | null
--> total_data_file_size_in_bytes | bigint | Total size in bytes of data files
SELECT * FROM db.t.nope;
--> error TABLE_OR_VIEW_NOT_FOUND
CREATE TABLE metrics (id INT, a STRING, b STRING) USING iceberg TBLPROPERTIES ('write.metadata.metrics.default' = 'counts', 'write.metadata.metrics.column.id' = 'full', 'write.metadata.metrics.column.a' = 'none');
INSERT INTO metrics VALUES (1, 'a', 'b');
SELECT value_counts, lower_bounds FROM db.metrics.files;
--> {1=1, 3=1} | {1=0x01000000}
