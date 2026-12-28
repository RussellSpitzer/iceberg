-- Schema changes that Spark must reject, and how schemas and sort orders are described
CREATE TABLE t (id INT NOT NULL, key STRUCT<a: INT NOT NULL, b: STRING> NOT NULL, opt STRING, m MAP<STRUCT<k: INT>, STRUCT<v: INT>>, arr ARRAY<STRUCT<e: INT>>, d DECIMAL(9, 2), f FLOAT, big BIGINT, dt DATE) USING iceberg;
ALTER TABLE t SET IDENTIFIER FIELDS id, key.a;
ALTER TABLE t ALTER COLUMN id DROP NOT NULL;
--> error IllegalArgumentException: Cannot add field id as an identifier field: not a required field
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t ALTER COLUMN key.a DROP NOT NULL;
--> error IllegalArgumentException: Cannot add field a as an identifier field: not a required field
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t ALTER COLUMN key DROP NOT NULL;
--> error IllegalArgumentException: Cannot add field a as an identifier field: must not be nested in an optional field 2: key: optional struct<10: a: required int, 11: b: optional string>
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t ALTER COLUMN missing DROP NOT NULL;
--> error AnalysisException: Missing field missing in table validation.db.t with schema:
--> since 4.0: Spark reports a missing column with its own error condition
--> error UNRESOLVED_COLUMN.WITH_SUGGESTION
ALTER TABLE t ALTER COLUMN opt SET NOT NULL;
--> error ExtendedAnalysisException: Cannot change nullable column to non-nullable: opt.; line 1 pos 0;
ALTER TABLE t DROP COLUMN id;
--> error IllegalArgumentException: Cannot delete identifier field 1: id: required int. To force deletion, also call setIdentifierFields to update identifier fields.
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP COLUMN key.a;
--> error IllegalArgumentException: Cannot delete identifier field 10: a: required int. To force deletion, also call setIdentifierFields to update identifier fields.
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP COLUMN arr.element;
--> error IllegalArgumentException: Cannot delete element type from list: list<struct<17: e: optional int>>
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP COLUMN m.key;
--> error IllegalArgumentException: Cannot delete map keys: map<struct<14: k: optional int>, struct<15: v: optional int>>
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t DROP COLUMN m.value.v;
ALTER TABLE t ADD COLUMN m.key.k2 INT;
--> error IllegalArgumentException: Cannot add fields to map keys: map<struct<14: k: optional int>, struct<>>
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t ADD COLUMN m.value.v2 INT;
ALTER TABLE t ADD COLUMN arr.element.e2 INT;
ALTER TABLE t ALTER COLUMN id TYPE BIGINT;
ALTER TABLE t ALTER COLUMN f TYPE DOUBLE;
ALTER TABLE t ALTER COLUMN d TYPE DECIMAL(12, 2);
ALTER TABLE t ALTER COLUMN d TYPE DECIMAL(12, 4);
--> error NOT_SUPPORTED_CHANGE_COLUMN
ALTER TABLE t ALTER COLUMN big TYPE INT;
--> error NOT_SUPPORTED_CHANGE_COLUMN
ALTER TABLE t ALTER COLUMN dt TYPE TIMESTAMP;
--> error IllegalArgumentException: Cannot change column type: dt: date -> timestamptz
--> since 4.2: Spark reports rejected table changes as UNSUPPORTED_TABLE_CHANGE
--> error UNSUPPORTED_TABLE_CHANGE
ALTER TABLE t ALTER COLUMN opt TYPE BINARY;
--> error NOT_SUPPORTED_CHANGE_COLUMN
ALTER TABLE t ADD COLUMN v VARIANT;
--> error UNSUPPORTED_DATATYPE
--> since 4.0: Spark added the VARIANT type
--> error IllegalStateException: Invalid schema for v2:
ALTER TABLE t ADD COLUMN def INT DEFAULT 5;
--> error UnsupportedOperationException: Cannot add column def since setting default values in Spark is currently unsupported
ALTER TABLE t WRITE ORDERED BY bucket(8, id), truncate(2, opt) DESC NULLS LAST, days(dt), key.b;
DESCRIBE TABLE EXTENDED t;
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/t |
--> Name | validation.db.t |
--> Owner | <user> |
--> Provider | iceberg |
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[key.a,id],sort-order=bucket(8, id) ASC NULLS FIRST, truncate(opt, 2) DESC NULLS LAST, days(dt) ASC NULLS FIRST, key.b ASC NULLS FIRST,write.distribution-mode=range,write.parquet.compression-codec=zstd] |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _last_updated_sequence_number | bigint |
--> _partition | struct<> |
--> _pos | bigint |
--> _row_id | bigint |
--> _spec_id | int |
--> arr | array<struct<e:int,e2:int>> | null
--> big | bigint | null
--> d | decimal(12,2) | null
--> dt | date | null
--> f | double | null
--> id | bigint | null
--> key | struct<a:int,b:string> | null
--> m | map<struct<k:int>,struct<v2:int>> | null
--> opt | string | null
--> since 4.0: Iceberg reports an empty table with statistics, and hides the row lineage columns of tables without them
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/t |
--> Name | validation.db.t |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[key.a,id],sort-order=bucket(8, id) ASC NULLS FIRST, truncate(opt, 2) DESC NULLS LAST, days(dt) ASC NULLS FIRST, key.b ASC NULLS FIRST,write.distribution-mode=range,write.parquet.compression-codec=zstd] |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> arr | array<struct<e:int,e2:int>> | null
--> big | bigint | null
--> d | decimal(12,2) | null
--> dt | date | null
--> f | double | null
--> id | bigint | null
--> key | struct<a:int,b:string> | null
--> m | map<struct<k:int>,struct<v2:int>> | null
--> opt | string | null
--> since 4.1: Spark shows the table type
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/t |
--> Name | validation.db.t |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[key.a,id],sort-order=bucket(8, id) ASC NULLS FIRST, truncate(opt, 2) DESC NULLS LAST, days(dt) ASC NULLS FIRST, key.b ASC NULLS FIRST,write.distribution-mode=range,write.parquet.compression-codec=zstd] |
--> Table_type | EXTERNAL |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> arr | array<struct<e:int,e2:int>> | null
--> big | bigint | null
--> d | decimal(12,2) | null
--> dt | date | null
--> f | double | null
--> id | bigint | null
--> key | struct<a:int,b:string> | null
--> m | map<struct<k:int>,struct<v2:int>> | null
--> opt | string | null
--> since 4.2: Spark shows the catalog, namespace and table name in separate rows
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Catalog | validation |
--> Database | db |
--> Location | /db/t |
--> Namespace | db |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[key.a,id],sort-order=bucket(8, id) ASC NULLS FIRST, truncate(opt, 2) DESC NULLS LAST, days(dt) ASC NULLS FIRST, key.b ASC NULLS FIRST,write.distribution-mode=range,write.parquet.compression-codec=zstd] |
--> Table | t |
--> Table_type | EXTERNAL |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> arr | array<struct<e:int,e2:int>> | null
--> big | bigint | null
--> d | decimal(12,2) | null
--> dt | date | null
--> f | double | null
--> id | bigint | null
--> key | struct<a:int,b:string> | null
--> m | map<struct<k:int>,struct<v2:int>> | null
--> opt | string | null
-- values that Spark hands over as filters, for every type
CREATE TABLE typed (b BOOLEAN, i INT, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(9, 2), s STRING, bin BINARY, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ) USING iceberg PARTITIONED BY (dt, hours(ts));
INSERT INTO typed VALUES (true, 1, 2, 1.5F, 2.5D, 3.25BD, 'x', X'0A', DATE '2024-01-01', TIMESTAMP '2024-01-01 10:00:00', TIMESTAMP_NTZ '2024-01-01 10:00:00'), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
JAVA overwrite typed ON b = true AND i = 1 AND l = 2L AND f = 1.5F AND d = 2.5D AND dec = 3.25BD AND s = 'x' AS SELECT * FROM typed WHERE false;
JAVA overwrite typed ON dt = DATE '2024-01-01' AS SELECT * FROM typed WHERE i = 1;
JAVA overwrite typed ON ts >= TIMESTAMP '2024-01-01 10:00:00' AND dt IS NOT NULL AS SELECT * FROM typed WHERE i = 1;
SELECT * FROM typed;
--> null | null | null | null | null | null | null | null | null | null | null
DELETE FROM typed WHERE dt <=> NULL;
SELECT count(*) FROM typed;
--> 0
-- identifier fields that the user vouches for become a primary key
CREATE TABLE keyed (id INT NOT NULL, name STRING NOT NULL) USING iceberg;
ALTER TABLE keyed SET IDENTIFIER FIELDS id, name;
ALTER TABLE keyed SET TBLPROPERTIES ('identifier-fields.rely' = 'true');
DESCRIBE EXTENDED keyed;
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/keyed |
--> Name | validation.db.keyed |
--> Owner | <user> |
--> Provider | iceberg |
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[name,id],identifier-fields.rely=true,write.parquet.compression-codec=zstd] |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _last_updated_sequence_number | bigint |
--> _partition | struct<> |
--> _pos | bigint |
--> _row_id | bigint |
--> _spec_id | int |
--> id | int | null
--> name | string | null
--> since 4.0: Iceberg reports an empty table with statistics, and hides the row lineage columns of tables without them
--> |  |
--> |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/keyed |
--> Name | validation.db.keyed |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[name,id],identifier-fields.rely=true,write.parquet.compression-codec=zstd] |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> id | int | null
--> name | string | null
--> since 4.1: Spark has constraints in the connector API and shows them, next to the table type
--> |  |
--> |  |
--> |  |
--> # Constraints |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Location | /db/keyed |
--> Name | validation.db.keyed |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[name,id],identifier-fields.rely=true,write.parquet.compression-codec=zstd] |
--> Table_type | EXTERNAL |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> iceberg_pk | PRIMARY KEY (name, id) NOT ENFORCED RELY |
--> id | int | null
--> name | string | null
--> since 4.2: Spark shows the catalog, namespace and table name in separate rows
--> |  |
--> |  |
--> |  |
--> # Constraints |  |
--> # Detailed Table Information |  |
--> # Metadata Columns |  |
--> Catalog | validation |
--> Database | db |
--> Location | /db/keyed |
--> Namespace | db |
--> Owner | <user> |
--> Provider | iceberg |
--> Statistics | 0 bytes, 0 rows | null
--> Table Properties | [current-snapshot-id=none,format=iceberg/parquet,format-version=2,identifier-fields=[name,id],identifier-fields.rely=true,write.parquet.compression-codec=zstd] |
--> Table | keyed |
--> Table_type | EXTERNAL |
--> Type | MANAGED |
--> _deleted | boolean |
--> _file | string |
--> _partition | struct<> |
--> _pos | bigint |
--> _spec_id | int |
--> iceberg_pk | PRIMARY KEY (name, id) NOT ENFORCED RELY |
--> id | int | null
--> name | string | null
