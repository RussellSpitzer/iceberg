<!--
  - Licensed to the Apache Software Foundation (ASF) under one
  - or more contributor license agreements.  See the NOTICE file
  - distributed with this work for additional information
  - regarding copyright ownership.  The ASF licenses this file
  - to you under the Apache License, Version 2.0 (the
  - "License"); you may not use this file except in compliance
  - with the License.  You may obtain a copy of the License at
  -
  -   http://www.apache.org/licenses/LICENSE-2.0
  -
  - Unless required by applicable law or agreed to in writing,
  - software distributed under the License is distributed on an
  - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  - KIND, either express or implied.  See the License for the
  - specific language governing permissions and limitations
  - under the License.
  -->

# What the validation cases cover

Each row lists test classes of the newest Spark module and the case that runs the same usage
pattern. A case covers the pattern, not every assertion of the class.

| Pattern | Case | Test classes |
|---|---|---|
| CREATE, CTAS, REPLACE, DROP, RENAME | `create-table`, `table-ddl` | TestCreateTable, TestCreateTableAsSelect, TestDropTable, TestUniqueTableLocation, TestSparkCatalogOperations |
| ALTER TABLE, schema evolution | `schema-evolution`, `partition-evolution` | TestAlterTable, TestAlterTableSchema, TestInsertSchemaEvolution, TestMergeSchemaEvolution |
| Partition fields, write order, identifier fields | `partition-evolution`, `write-distribution` | TestAlterTablePartitionFields, TestSetWriteDistributionAndOrdering, TestSparkDistributionAndOrderingUtil, TestExtendedParser, TestMetadataTablesWithPartitionEvolution |
| Column defaults | `create-table`, `format-v3` | TestSparkDefaultValues |
| Namespaces | `namespaces` | TestNamespaceSQL |
| Session catalog (Hive) | `session-catalog` | TestSparkSessionCatalog, TestSparkCatalog, TestIcebergSourceHiveTables |
| Path tables | `path-tables` | TestPathIdentifier, TestIcebergSourceHadoopTables, TestTables |
| INSERT | `insert`, `write-distribution` | TestUnpartitionedWrites, TestPartitionedWrites, TestPartitionedWritesAsSelect, TestRequiredDistributionAndOrdering |
| Branch writes and WAP | `branch-writes` | TestPartitionedWritesToBranch, TestUnpartitionedWritesToBranch, TestPartitionedWritesToWapBranch |
| DELETE, UPDATE, MERGE | `row-level-copy-on-write`, `row-level-merge-on-read`, `merge-clauses` | TestDelete, TestUpdate, TestMerge, TestDeleteFrom, TestCopyOnWriteDelete, TestCopyOnWriteUpdate, TestCopyOnWriteMerge, TestMergeOnReadDelete, TestMergeOnReadUpdate, TestMergeOnReadMerge |
| Row lineage | `format-v3`, `metadata-tables` | TestRowLevelOperationsWithLineage, TestCopyOnWriteWithLineage, TestMergeOnReadWithLineage |
| Conflict checks | `dataframe-validation` | TestConflictValidation |
| Branch and tag DDL | `refs-ddl` | TestBranchDDL, TestTagDDL, TestReplaceBranch |
| Time travel and read options | `time-travel`, `dataframe` | TestSelect, TestSnapshotSelection, TestDataSourceOptions, TestSparkReadConf, TestSparkWriteConf |
| Metadata tables and columns | `metadata-tables` | TestMetadataTables, TestMetadataTableReadableMetrics, TestSparkMetadataColumns, TestMetaColumnProjectionWithStageScan, TestWriteMetricsConfig, TestPositionDeletesTable |
| Views | `views` | TestViews |
| Changelog | `changelog` | TestChangelogTable, TestSparkChangelog, TestChangelogReader, TestChangelogIterator, TestCreateChangelogViewProcedure |
| Procedures that move snapshots | `snapshot-procedures`, `branch-writes` | TestRollbackToSnapshotProcedure, TestRollbackToTimestampProcedure, TestSetCurrentSnapshotProcedure, TestAncestorsOfProcedure, TestCherrypickSnapshotProcedure, TestPublishChangesProcedure, TestFastForwardBranchProcedure |
| Maintenance procedures | `maintenance-procedures`, `procedures` | TestRewriteDataFilesProcedure, TestRewriteManifestsProcedure, TestRewritePositionDeleteFilesProcedure, TestRewritePositionDeleteFiles, TestExpireSnapshotsProcedure, TestRemoveOrphanFilesProcedure, TestRewriteTablePathProcedure, TestRegisterTableProcedure, TestComputeTableStatsProcedure, TestComputePartitionStatsProcedure, TestRepairTableProcedure |
| Migration | `table-migration` | TestAddFilesProcedure, TestSnapshotTableProcedure, TestMigrateTableProcedure, TestSnapshotTableAction, TestMigrateTableAction, TestCreateActions |
| Java actions | `actions`, `maintenance-procedures` | TestRewriteDataFilesAction, TestExpireSnapshotsAction, TestDeleteReachableFilesAction, TestRemoveOrphanFilesAction, TestRemoveOrphanFilesAction3, TestRewriteManifestsAction, TestRewritePositionDeleteFilesAction, TestRemoveDanglingDeleteAction, TestRewriteTablePathsAction, TestComputeTableStatsAction, TestComputePartitionStatsAction, TestRepairTableAction, TestRepairMetrics, TestSparkFileRewriteRunners, TestSparkShufflingDataRewritePlanner |
| DataFrame reads and writes | `dataframe`, `dataframe-validation` | TestDataFrameWriterV2, TestDataFrameWriterV2Coercion, TestIcebergSource, TestIcebergSourceTablesBase, TestIcebergSpark, TestSparkDataWrite, TestCompressionSettings |
| Streaming | `streaming` | TestStructuredStreaming, TestStructuredStreamingRead3 |
| Pushdown and pruning | `plans`, `plans-pushdown` | TestFilterPushDown, TestAggregatePushDown, TestSparkAggregates, TestFilteredScan, TestPartitionPruning, TestIdentityPartitionData, TestPartitionValues, TestRuntimeFiltering, TestSystemFunctionPushDownDQL, TestSystemFunctionPushDownInRowLevelOperations, TestSparkV2Filters, TestSparkScan |
| Joins | `plans-joins` | TestStoragePartitionedJoins, TestStoragePartitionedJoinsInRowLevelOperations, TestScanBroadcastReuse |
| Iceberg functions | `functions-and-casts`, `session-catalog` | TestSparkFunctions, TestFunctionCatalog, TestSparkBucketFunction, TestSparkTruncateFunction, TestSparkYearsFunction, TestSparkMonthsFunction, TestSparkDaysFunction, TestSparkHoursFunction |
| Caching and refresh | `caching` | TestRefreshTable, TestCachedTableRefresh, TestTempViewRefresh, TestRepeatedTableAccess, TestIncrementallyConstructedQueries |
| File formats, types, projection | `format-parquet`, `format-orc`, `format-avro` | TestParquetDataFrameWrite, TestORCDataFrameWrite, TestAvroDataFrameWrite, TestParquetScan, TestParquetVectorizedScan, TestAvroScan, TestTimestampWithoutZone, TestReadProjection, TestSparkReadProjection, TestSparkReaderDeletes, TestSparkOrcReadMetadataColumns, TestSparkParquetReadMetadataColumns |
| Variant and geospatial types | `format-v3`, `create-table` | TestSparkVariants, TestSparkVariantRead, TestVariantShredding, TestSparkGeospatial |
| Commits by others between a read and its write | `concurrent-merge`, `concurrent-update-delete` | (new, on top of the conflict tests of the row-level classes) |
| REST catalog, with an in-process server | `rest-catalog`, `rest-views`, `rest-scan-planning` | TestRemoteScanPlanning, TestRestDropPurgeTable, TestReferencedByViewChain, TestViewCatalogCache |
| Encryption, with an in-process key service | `encryption` | TestCTASEncryption, TestTableEncryption, TestRepairTableActionEncryption, TestBatchDataReaderEncryption, TestChangelogRowReaderEncryption, TestPositionDeletesRowReaderEncryption, TestRowDataReaderEncryption |
| Metrics in the Spark UI and snapshot summaries | `metrics` | TestCopyOnWriteDeleteMetrics, TestCopyOnWriteUpdateMetrics, TestCopyOnWriteMergeMetrics, TestMergeOnReadDeleteMetrics, TestMergeOnReadUpdateMetrics, TestMergeOnReadMergeMetrics, TestDeleteMetrics, TestUpdateMetrics, TestMergeMetrics, TestInsertMetrics, TestSparkReadMetrics, TestSparkWriteMetrics, TestSparkWriterMetrics, TestScanDuration |
| Failed writes | `write-failures` | TestWriteAborts |
| Rewrites that commit in groups | `actions`, `maintenance-procedures` | TestFileRewriteCoordinator, TestSparkStagedScan |
| Catalog cache, Hadoop overrides, mapped names | `catalog-options` | TestSparkCatalogCacheExpiration, TestSparkCatalogHadoopOverrides, TestSparkCatalogIdentifierMapping |
| Unknown partition transforms | `forward-compatibility` | TestForwardCompatibility |
| Streaming limits, offsets and async planning | `streaming-planning` | TestAsyncSparkMicroBatchPlanner, TestMicroBatchPlanningUtils, TestStreamingOffset, TestStreamingInitialOffsetStore, TestStreamingCheckpointHadoopIO |
| Rejected schema changes, primary keys, descriptions | `table-changes` | TestSparkTable, TestSpark3Util, TestSparkValueConverter |
| Values of every type in partitions and statistics | `partition-types`, `create-table`, `format-v3` | TestSparkUtil, TestSparkSchemaUtil, TestSparkDataFile, TestSparkDateTimes, TestInternalRowWrapper, TestStructInternalRowGeospatial, TestStructInternalRowVariant |
| Readers and writers of each file format | `readers`, `format-parquet`, `format-orc`, `format-avro` | TestSparkFileWriterFactory, TestSparkPartitioningWriters, TestSparkPositionDeltaWriters, TestSparkRollingFileWriters, TestSparkDVWriters, TestSparkReaderWithBloomFilter, TestOrcWrite, TestSparkAvroReader, TestSparkFormatModel, TestSparkOrcReader, TestSparkParquetReader, TestSparkParquetWriter, TestSparkRecordOrcReaderWriter, TestSparkVectorizedFormatModel, TestVectorizedOrcDataReader, TestParquetVectorizedReads, TestParquetDictionaryEncodedVectorizedReads, TestParquetDictionaryFallbackToPlainEncodingVectorizedReads, TestPositionDeletesReader, TestSparkExecutorCache |
| Equality deletes and Avro enums from other engines | `foreign-files` | TestColumnarBatchUtil, TestSparkAvroEnums |
| Readers close their files | `open-files` | TestBaseReader |
| Planning on executors, Java and Kryo serialization | `planning-distributed`, `planning-distributed-kryo` | TestDataFileSerialization, TestFileIOSerialization, TestHadoopMetricsContextSerialization, TestManifestFileSerialization, TestScanTaskSerialization, TestTableSerialization, TestSerializableFileIOWithSize, TestSparkTableUtil, TestSparkDistributedDataScanDeletes, TestSparkDistributedDataScanFilterFiles, TestSparkDistributedDataScanJavaSerialization, TestSparkDistributedDataScanKryoSerialization, TestSparkDistributedDataScanReporting |

# What is left out

| Reason | Test classes |
|---|---|
| Calls one scan object from several threads, which no query does | TestSparkCopyOnWriteScanConcurrency |
| Tests a reader that no scan uses yet | TestMergingSortedRowDataReader |
| Tests the Avro object model for Parquet, which Spark does not use | TestParquetAvroReader, TestParquetAvroWriter |
| Checks numbers that only tune parallelism, not results | TestSparkCompressionUtil, TestSparkPlanningUtil |
