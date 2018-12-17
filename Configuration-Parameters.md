This page lists configuration parameters used to globally configure Waimak flows. These can be set in the same way all other [Spark configuration properties](https://spark.apache.org/docs/latest/configuration.html) can be set: through `spark-defaults`, using `--conf` when calling `spark-submit`, and directly when creating the SparkSession.

# Waimak Core

Property Name | Default | Meaning
------------- | ------- | -------
`spark.waimak.fs.defaultFS` | Value of `fs.defaultFS` in `core-site.xml` | Set the URI of the FileSystem object on a Waimak flow. This URI must match and is used by all staged writes on the flow (i.e. [`ParquetDataCommitter`](Advanced-Actions#committing-groups-with-push) and the [Cache as Parquet action](Actions#cache-as-parquet-action)), including writes to temporary directories, as well as by the [`HadoopDBConnector` objects](Hadoop-Database-Connectors).

# Waimak Storage