-- Moving Parquet tables to Iceberg
CREATE TABLE spark_catalog.default.src (id INT, p STRING) USING parquet PARTITIONED BY (p) LOCATION '${tmp}/src';
INSERT INTO spark_catalog.default.src VALUES (1, 'a'), (2, 'b');
CREATE TABLE added (id INT, p STRING) USING iceberg PARTITIONED BY (p);
CREATE NAMESPACE files.db;
CREATE TABLE files.db.added (id INT, p STRING) USING iceberg PARTITIONED BY (p);
CALL files.system.add_files(table => 'db.added', source_table => '`parquet`.`${tmp}/src`');
--> 2 | null
SELECT * FROM files.db.added;
--> 1 | a
--> 2 | b
CALL files.system.add_files(table => 'db.added', source_table => '`parquet`.`${tmp}/src`', partition_filter => map('p', 'a'));
--> error IllegalStateException: Cannot complete import because data files to be imported already exist within the target table: file:${tmp}/src/p=a/part-00000-<uuid>.c000.snappy.parquet.  This is disabled by default as Iceberg is not designed for multiple references to the same file within the same table.  If you are sure, you may set 'check_duplicate_files' to false to force the import.
CALL files.system.add_files(table => 'db.added', source_table => '`parquet`.`${tmp}/src`', partition_filter => map('p', 'a'), check_duplicate_files => false);
--> 1 | null
CALL files.system.add_files(table => 'db.added', source_table => '`parquet`.`${tmp}/src`', partition_filter => map('nope', 'a'));
--> error IllegalArgumentException: Cannot add files to target table files.db.added. files.db.added is partitioned but the specified partition filter refers to columns that are not partitioned: [nope] . Valid partition columns: [p]
SELECT * FROM files.db.added;
--> 1 | a
--> 1 | a
--> 2 | b
CALL files.system.add_files(table => 'db.added', source_table => 'spark_catalog.default.src', check_duplicate_files => false);
--> 2 | null
CALL spark_catalog.system.snapshot(source_table => 'spark_catalog.default.src', table => 'spark_catalog.default.snap', location => '${tmp}/snap');
--> 2
SELECT * FROM spark_catalog.default.snap;
--> 1 | a
--> 2 | b
CALL spark_catalog.system.migrate(table => 'spark_catalog.default.src');
--> 2
SELECT * FROM spark_catalog.default.src;
--> 1 | a
--> 2 | b
DROP TABLE spark_catalog.default.snap;
DROP TABLE spark_catalog.default.src;
DROP TABLE IF EXISTS spark_catalog.default.src_BACKUP_;
