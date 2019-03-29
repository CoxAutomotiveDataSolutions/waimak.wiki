This page lists configuration parameters used to globally configure Waimak flows. These can be set in the same way all other [Spark configuration properties](https://spark.apache.org/docs/latest/configuration.html) can be set: through `spark-defaults`, using `--conf` when calling `spark-submit`, and directly when creating the SparkSession.

# Waimak Core

Property Name | Default | Meaning
------------- | ------- | -------
`spark.waimak.fs.defaultFS` | Value of `fs.defaultFS` in `core-site.xml` | Set the URI of the FileSystem object on a Waimak flow. This URI must match and is used by all staged writes on the flow (i.e. [`ParquetDataCommitter`](Advanced-Actions#committing-groups-with-push) and the [Cache as Parquet action](Actions#cache-as-parquet-action)), including writes to temporary directories, as well as by the [`HadoopDBConnector` objects](Hadoop-Database-Connectors).
`spark.waimak.dataflow.cacheReusedCommittedLabels` | `true` | Whether to requested the committers to cache the underlying labels on the flow before writing them out (see [Creating commit groups with Commit](Advanced-Actions#creating-commit-groups-with-commit) and the [Cache as Parquet action](Actions#cache-as-parquet-action))

# Waimak Storage
Property Name | Default | Meaning
------------- | ------- | -------
`spark.waimak.storage.trashMaxAgeMs` | `86400000` | Maximum age of old region files kept in the `.Trash` folder after a compaction has happened
`spark.waimak.storage.smallRegionRowThreshold` | `50000000` | The row number threshold to use for determining small regions to be compacted
<code>spark.waimak.storage.<br>compactionPartitionerImplementation</code> | `com.coxautodata.waimak.storage.TotalBytesPartitioner` | The class name of the compaction partitioner implementation to use. This object dictates how many partitions should be generated in each region during compaction. An alternative implementation to the default is also available to use: `com.coxautodata.waimak.storage.TotalCellsPartitioner`
`spark.waimak.storage.bytesPerPartition` | `250000000` | Approximate maximum number of bytes to be in each partition file. Adjust this to control output file size. Use with the `TotalBytesPartitioner`
`spark.waimak.storage.maxRecordsToSample` | `1000` | Maximum records to sample when calculating the number of bytes in a partition. Use -1 for no sampling. Use with the `TotalBytesPartitioner`
`spark.waimak.storage.cellsPerPartition` | `2500000` | Approximate maximum number of cells (numRows * numColumns) to be in each partition file. Adjust this to control output file size. Use with the `TotalCellsPartitioner`
`spark.waimak.storage.recompactAll` | `false` | Whether to recompact all regions regardless of size (i.e. ignore `spark.waimak.storage.smallRegionRowThreshold` and compaction window check)