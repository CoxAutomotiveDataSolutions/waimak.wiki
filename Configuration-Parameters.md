This page lists configuration parameters used to globally configure Waimak flows. These can be set in the same way all other [Spark configuration properties](https://spark.apache.org/docs/latest/configuration.html) can be set: through `spark-defaults`, using `--conf` when calling `spark-submit`, and directly when creating the SparkSession.

This page does not include the configuration values set for configuration extensions. See [Configuration Extensions](configuration-extensions) for details on setting values for the extensions.

# Waimak Core

Property Name | Default | Meaning
------------- | ------- | -------
`spark.waimak.fs.defaultFS` | Value of `fs.defaultFS` in `core-site.xml` | Set the URI of the FileSystem object on a Waimak flow. This URI must match and is used by all staged writes on the flow (i.e. [`ParquetDataCommitter`](Advanced-Actions#committing-groups-with-push) and the [Cache as Parquet action](Actions#cache-as-parquet-action)), including writes to temporary directories, as well as by the [`HadoopDBConnector` objects](Hadoop-Database-Connectors).
<code>spark.waimak.dataflow.cacheReusedCommittedLabels</code> | `true` | Whether to requested the committers to cache the underlying labels on the flow before writing them out (see [Creating commit groups with Commit](Advanced-Actions#creating-commit-groups-with-commit) and the [Cache as Parquet action](Actions#cache-as-parquet-action))
<code>spark.waimak.dataflow.cacheOnlyReusedLabels</code> | `true` | Whether to only perform the [Cache as Parquet actions](Actions#cache-as-parquet-action) if labels are used more than once as inputs in the flow. Set this to false to force all cache as Parquet actions to actually happen
<code>spark.waimak.dataflow.maxIterationsForExtensionManipulationsToStabalise</code> | 10 | Maximum number of iterations to pass through all extension manipulations before all are stabilised. It is very unlikely you will need to change this parameter as it has no effect on performance.
<code>spark.waimak.metastore.forceRecreateTables</code> | `false` | Force recreate (drop+create) of all tables submitted through connector objects. This should be done in case of underlying schema changes to data files.
`spark.waimak.dataflow.removeTempAfterExecution` | `true` | Whether the clean up the temporary folder (if given) used during flow execution after execution has finished. In all cases, the directory will not be deleted if flow execution fails.

# Waimak Storage
Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.storage.trashMaxAgeMs</code> | `86400000` | Maximum age of old region files kept in the `.Trash` folder after a compaction has happened
<code>spark.waimak.storage.smallRegionRowThreshold</code> | `50000000` | The row number threshold to use for determining small regions to be compacted
<code>spark.waimak.storage.compactionPartitionerImplementation</code> | <code>com.coxautodata.waimak.storage.TotalBytesPartitioner</code> | The class name of the compaction partitioner implementation to use. This object dictates how many partitions should be generated in each region during compaction. An alternative implementation to the default is also available to use: <code>com.coxautodata.waimak.storage.TotalCellsPartitioner</code>
<code>spark.waimak.storage.bytesPerPartition</code> | `250000000` | Approximate maximum number of bytes to be in each partition file. Adjust this to control output file size. Use with the `TotalBytesPartitioner`
<code>spark.waimak.storage.maxRecordsToSample</code> | `1000` | Maximum records to sample when calculating the number of bytes in a partition. Use -1 for no sampling. Use with the `TotalBytesPartitioner`
<code>spark.waimak.storage.cellsPerPartition</code> | `2500000` | Approximate maximum number of cells (numRows * numColumns) to be in each partition file. Adjust this to control output file size. Use with the `TotalCellsPartitioner`
<code>spark.waimak.storage.recompactAll</code> | `false` | Whether to recompact all regions regardless of size (i.e. ignore <code>spark.waimak.storage.smallRegionRowThreshold</code> and compaction window check)
<code>spark.waimak.storage.updateMetadata</code> | `false` | Whether to update the metadata (call the metadata retrieval function and persist the result) for existing tables e.g. in case of primary key or history retention table properties changing

# Waimak Configuration
Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.config.propertyProviderBuilderObjects</code> | Empty list | Comma-separated list of property provider builder object fully-qualified class names to instantiate. Set this to have the config parser use the custom objects to search for configuration parameter values in these property providers.
<code>spark.waimak.config.propertiesFileURI</code> | No default | URI of the properties file used by the <code>PropertiesFilePropertyProviderBuilder</code> object. File will be opened using an Hadoop FileSystem object, therefore URI must be supported by your Hadoop libraries and configuration must be present in the HadoopConfiguration on the SparkSession. Used when <code>spark.waimak.config.propertyProviderBuilderObjects</code> includes <code>com.coxautodata.waimak.configuration.PropertiesFilePropertyProviderBuilder</code>.

# Waimak Configuration Databricks
The following configuration properties are used when <code>spark.waimak.config.propertyProviderBuilderObjects</code> includes <code>com.coxautodata.waimak.configuration.DatabricksSecretsPropertyProviderBuilder</code>.

Property Name | Default | Meaning
------------- | ------- | -------
<code>spark.waimak.config.databricksSecretScopes</code> | No default | A comma separated list of Databricks secret scopes to check when searching for parameter values. If none are set, all available secret scopes are checked.
<code>spark.waimak.config.databricksReplaceSpecialCharactersInKey</code> | `true` | Whether to replace all special (non alphanumeric or -) characters with - in the key names. Needed for secret scopes backed by repositories that do not support special characters.