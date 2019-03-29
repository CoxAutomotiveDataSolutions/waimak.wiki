This page lists configuration parameters used to globally configure Waimak flows. These can be set in the same way all other [Spark configuration properties](https://spark.apache.org/docs/latest/configuration.html) can be set: through `spark-defaults`, using `--conf` when calling `spark-submit`, and directly when creating the SparkSession.

# Waimak Core

Property Name | Default | Meaning
------------- | ------- | -------
`spark.waimak.fs.defaultFS` | Value of `fs.defaultFS` in `core-site.xml` | Set the URI of the FileSystem object on a Waimak flow. This URI must match and is used by all staged writes on the flow (i.e. [`ParquetDataCommitter`](Advanced-Actions#committing-groups-with-push) and the [Cache as Parquet action](Actions#cache-as-parquet-action)), including writes to temporary directories, as well as by the [`HadoopDBConnector` objects](Hadoop-Database-Connectors).
<code>spark.waimak.dataflow.&#8203;cacheReusedCommittedLabels</code> | `true` | Whether to requested the committers to cache the underlying labels on the flow before writing them out (see [Creating commit groups with Commit](Advanced-Actions#creating-commit-groups-with-commit) and the [Cache as Parquet action](Actions#cache-as-parquet-action))
<code>spark.waimak.metastore.&#8203;forceRecreateTables</code> | `false` | Force recreate (drop+create) of all tables submitted through connector objects. This should be done in case of underlying schema changes to data files.

# Waimak Storage
Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.storage.&#8203;trashMaxAgeMs</code> | `86400000` | Maximum age of old region files kept in the `.Trash` folder after a compaction has happened
<code>spark.waimak.storage.&#8203;smallRegionRowThreshold</code> | `50000000` | The row number threshold to use for determining small regions to be compacted
<code>spark.waimak.storage.&#8203;compactionPartitioner&#8203;Implementation</code> | <code>com.coxautodata.&#8203;waimak.storage.&#8203;TotalBytesPartitioner</code> | The class name of the compaction partitioner implementation to use. This object dictates how many partitions should be generated in each region during compaction. An alternative implementation to the default is also available to use: <code>com.coxautodata.waimak.storage.&#8203;TotalCellsPartitioner</code>
<code>spark.waimak.storage.&#8203;bytesPerPartition</code> | `250000000` | Approximate maximum number of bytes to be in each partition file. Adjust this to control output file size. Use with the `TotalBytesPartitioner`
<code>spark.waimak.storage.&#8203;maxRecordsToSample</code> | `1000` | Maximum records to sample when calculating the number of bytes in a partition. Use -1 for no sampling. Use with the `TotalBytesPartitioner`
<code>spark.waimak.storage.&#8203;cellsPerPartition</code> | `2500000` | Approximate maximum number of cells (numRows * numColumns) to be in each partition file. Adjust this to control output file size. Use with the `TotalCellsPartitioner`
<code>spark.waimak.storage.&#8203;recompactAll</code> | `false` | Whether to recompact all regions regardless of size (i.e. ignore <code>spark.waimak.storage.&#8203;smallRegionRowThreshold</code> and compaction window check)
<code>spark.waimak.storage.&#8203;updateMetadata</code> | `false` | Whether to update the metadata (call the metadata retrieval function and persist the result) for existing tables e.g. in case of primary key or history retention table properties changing

# Waimak Configuration
Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.config.&#8203;propertyProviderBuilderObjects</code> | Empty list | Comma-separated list of property provider builder object fully-qualified class names to instantiate. Set this to have the config parser use the custom objects to search for configuration parameter values in these property providers.
<code>spark.waimak.config.&#8203;propertiesFileURI</code> | No default | URI of the properties file used by the <code>PropertiesFilePropertyProviderBuilder</code> object. Used when <code>spark.waimak.config.&#8203;propertyProviderBuilderObjects</code> includes <code>com.coxautodata.&#8203;waimak.configuration.&#8203;PropertiesFilePropertyProviderBuilder</code>. File will be opened using an Hadoop FileSystem object, therefore URI must be supported by your Hadoop libraries and configuration must be present in the HadoopConfiguration on the SparkSession.

# Waimak Configuration Databricks
The following configuration properties are used when <code>spark.waimak.config.&#8203;propertyProviderBuilderObjects</code> includes <code>com.coxautodata.&#8203;waimak.configuration.&#8203;DatabricksSecretsPropertyProviderBuilder</code>.

Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.config.&#8203;databricksSecretScopes</code> | No default | A comma separated list of Databricks secret scopes to check when searching for parameter values. If none are set, all available secret scopes are checked.
<code>spark.waimak.config.&#8203;databricksReplaceSpecialCharactersInKey</code> | `true` | Whether to replace all special (non alphanumeric or -) characters with - in the key names. Needed for secret scopes backed by repositories that do not support special characters.