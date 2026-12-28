-- Tables with a partition transform that this Iceberg version does not know
CREATE NAMESPACE files.db;
CREATE TABLE files.db.t (id INT, data STRING) USING iceberg PARTITIONED BY (id);
INSERT INTO files.db.t VALUES (1, 'a'), (2, 'b');
JAVA copyMetadata files.db.t OPTIONS (to=${tmp}/v1.metadata.json, replace="transform":"identity", with="transform":"zero");
CALL spark_catalog.system.register_table(table => 'default.unknown', metadata_file => '${tmp}/v1.metadata.json');
--> <id> | 2 | 2
DESCRIBE TABLE spark_catalog.default.unknown;
--> |  |
--> # Partitioning |  |
--> Part 0 | zero(id) |
--> data | string | null
--> id | int | null
SELECT * FROM spark_catalog.default.unknown;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
SELECT id FROM spark_catalog.default.unknown;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
JAVA load spark_catalog.default.unknown;
--> 1 | a
--> 2 | b
--> since 4.1: Spark compares the metadata columns of catalog tables before it runs a query
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
JAVA load ${tmp}/v1.metadata.json;
--> 1 | a
--> 2 | b
--> since 4.1: Spark compares the metadata columns of catalog tables before it runs a query
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
JAVA copyMetadata files.db.t OPTIONS (to=${tmp}/unknown/metadata/v1.metadata.json, replace="transform":"identity", with="transform":"zero");
JAVA load ${tmp}/unknown;
--> 1 | a
--> 2 | b
--> since 4.1: Spark compares the metadata columns of catalog tables before it runs a query
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
SELECT * FROM spark_catalog.default.unknown WHERE id = 1;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
EXPLAIN SELECT * FROM spark_catalog.default.unknown WHERE id = 1;
--> Error
SELECT count(*) FROM spark_catalog.default.unknown.files;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
INSERT INTO spark_catalog.default.unknown VALUES (3, 'c');
--> error UnsupportedOperationException: Cannot write using unsupported transforms: zero
DELETE FROM spark_catalog.default.unknown WHERE id = 1;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
UPDATE spark_catalog.default.unknown SET data = 'z' WHERE id = 1;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
CREATE TABLE src (id INT, data STRING) USING iceberg;
INSERT INTO src VALUES (4, 'd');
JAVA stream validation.db.src OPTIONS (to=spark_catalog.default.unknown, checkpoint=${tmp}/cp);
--> error UnsupportedOperationException: Cannot write using unsupported transforms: zero
SELECT * FROM spark_catalog.default.unknown;
--> error ValidationException: Cannot build table partition type, unknown transforms: [zero]
CALL spark_catalog.system.rewrite_data_files('default.unknown');
--> 0 | 0 | <bytes> | 0 | 0
DROP TABLE spark_catalog.default.unknown;
