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
| Statements and options common in projects that use Iceberg | `common-usage` | (none, taken from public code) |
| Catalog cache, Hadoop overrides, mapped names | `catalog-options` | TestSparkCatalogCacheExpiration, TestSparkCatalogHadoopOverrides, TestSparkCatalogIdentifierMapping |
| Unknown partition transforms | `forward-compatibility` | TestForwardCompatibility |
| Streaming limits, offsets and async planning | `streaming-planning` | TestAsyncSparkMicroBatchPlanner, TestMicroBatchPlanningUtils, TestStreamingOffset, TestStreamingInitialOffsetStore, TestStreamingCheckpointHadoopIO |
| Rejected schema changes, primary keys, descriptions | `table-changes` | TestSparkTable, TestSpark3Util, TestSparkValueConverter |
| Values of every type in partitions and statistics | `partition-types`, `create-table`, `format-v3` | TestSparkUtil, TestSparkSchemaUtil, TestSparkDataFile, TestSparkDateTimes, TestInternalRowWrapper, TestStructInternalRowGeospatial, TestStructInternalRowVariant |
| Readers and writers of each file format | `readers`, `format-parquet`, `format-orc`, `format-avro` | TestSparkFileWriterFactory, TestSparkPartitioningWriters, TestSparkPositionDeltaWriters, TestSparkRollingFileWriters, TestSparkDVWriters, TestSparkReaderWithBloomFilter, TestOrcWrite, TestSparkAvroReader, TestSparkFormatModel, TestSparkOrcReader, TestSparkParquetReader, TestSparkParquetWriter, TestSparkRecordOrcReaderWriter, TestSparkVectorizedFormatModel, TestVectorizedOrcDataReader, TestParquetVectorizedReads, TestParquetDictionaryEncodedVectorizedReads, TestParquetDictionaryFallbackToPlainEncodingVectorizedReads, TestPositionDeletesReader, TestSparkExecutorCache |
| Equality deletes and Avro enums from other engines | `foreign-files` | TestColumnarBatchUtil, TestSparkAvroEnums |
| Readers close their files | `open-files` | TestBaseReader |
| Planning on executors, Java and Kryo serialization | `planning-distributed`, `planning-distributed-kryo` | TestDataFileSerialization, TestFileIOSerialization, TestHadoopMetricsContextSerialization, TestManifestFileSerialization, TestScanTaskSerialization, TestTableSerialization, TestSerializableFileIOWithSize, TestSparkTableUtil, TestSparkDistributedDataScanDeletes, TestSparkDistributedDataScanFilterFiles, TestSparkDistributedDataScanJavaSerialization, TestSparkDistributedDataScanKryoSerialization, TestSparkDistributedDataScanReporting |

# Reported problems

Cases taken from GitHub issues and mailing list threads. "Wrong today" means that the result of the
newest version is still wrong, so a fix shows up as a changed result.

| Topic | Case | Wrong today | Correct today |
|---|---|---|---|
| Partition fields that are dropped, renamed or added back | `partition-source-columns` | #19435, #10234, #19388, #19117, #19139, #19195, #19286, #19270, #19284, #19411, #19306, #19140, #19409, #19408, #19406 | #19407, #17425, #17915 |
| Filters with NULL, NaN and other values | `filter-semantics` | #19110, #18412, #18672, #19434, #18605, #19264, #18723, #19191, #19064, #15502, #19023, #12702 | #15069, #15128, #14995, #17345 |
| Branches, tags and write-audit-publish | `branch-targets` | #19417 (since 4.1), #19686, #19194, #19188, #19141, #19558, #19644, #15060 | #19118 (since 4.1), #14953, #18713 |
| Changelogs | `changelog-values` | #19412, #19307, #19192, #19193 | #18211, #14851 |
| Structs, renames and defaults | `struct-changes` | #19305, #19137, #19189, #19285, #16510, #19271, #19269, #18305, #10751, #19273 | #19138, #16246, #19272, #16690 |
| Delete files, cherry-picks and maintenance | `delete-files` | #19404, #19190, #19374, #18620, #19405, #19304, #19287, #19478, #16418, #18386 | #18601 |
| Several scans of a table, joins on partitions | `scan-reuse-and-joins` | | #18556 (since 4.2), #15349, #15119, #10450, #13530, #15610 |
| Table replacement next to another writer | `concurrent-replace` | #16942 | |
| MERGE, parameters, views, DataFrames | `common-usage` | #17288 (since 4.0) | #14585, #16451, #16625, #15741 |
| MERGE that Spark plans as an append | `concurrent-merge` | #12653 | |
| Limits of types, statistics, files of other writers | `value-boundaries` | #9767, #13105, #18111, #12915, #17027, #9713, #19753, #18173, #19318, #13703 | #9831, #9898, #10225, #10258, #11085 (since 4.2), #11650, #12441, #13077 (since 4.2), #13328, #13485, #14046, #14430, #16341, #16502, #17301, #17439, #17561, #17632, #17655, #18292, #18543, #18988 |
| Compaction, table copies, statistics, imports | `maintenance-problems` | #14056, #10017, #19142, #18937, #12168, #12823, #11105, #10742, #9784, #14123 | #6257, #10022, #11014, #11147, #11438, #12076, #12529, #12586, #13207, #13634, #13667, #13671, #14091, #14162, #14619, #14667, #14814, #15332, #16662, #16971, #17203, #17498 |
| Streams after maintenance | `streaming-recovery` | #19484, #18000 | #7226, #10117, #10156, #12444, #17001, #18068 |
| Names, properties, catalogs, nested schema changes | `names-and-properties` | #13807, #16238, #12223, #11762 | #8849, #9869, #9893, #10115, #10274, #10279, #10550, #10758, #11090, #11162, #11435, #11524, #11701, #11777, #11872, #11950, #12442, #12738, #13115, #13388, #14043, #14175, #14655, #14743, #15236, #15273, #15307, #15427, #18256 |
| Row-level commands, equality deletes, changelogs | `row-level-problems` | #15826, #18618, #18619, #19333 | #7851, #9791, #9827, #10108, #10247, #10357, #10619, #11341, #11709, #11922, #11953, #12467, #12558, #12661, #13092 (since 4.1), #13287, #14239, #15039, #19556 |
| Questions from the dev list: filters, imported files, writes | `dev-list-questions` | #14216, #9497, #7949, #14265 | #4849 |

Not covered: #18004 is a race inside one scan that a case cannot trigger reliably, #19410 depends on the
order in which manifests are read, and #17042 needs a file that was added twice.
#17202, #13651 and #19653 need commits that overlap in the middle of a maintenance action or a table
replacement, #19694 needs a REST catalog and an incremental copy, #15296 a view with several SQL
dialects, #18479 and #17749 nanosecond timestamps, which Spark cannot read or write, and #18155 is
only visible in the view metadata.

# What is left out

| Reason | Test classes |
|---|---|
| Calls one scan object from several threads, which no query does | TestSparkCopyOnWriteScanConcurrency |
| Tests a reader that no scan uses yet | TestMergingSortedRowDataReader |
| Tests the Avro object model for Parquet, which Spark does not use | TestParquetAvroReader, TestParquetAvroWriter |
| Checks numbers that only tune parallelism, not results | TestSparkCompressionUtil, TestSparkPlanningUtil |
