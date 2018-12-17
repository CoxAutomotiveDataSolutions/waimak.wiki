The Hadoop Database Connectors are connection objects used by the `ParquetDataCommitter` object and are a Waimak abstraction over an Hadoop-based Metastore database connection (i.e. Hive or Impala). They are used to generate correct SQL schema DDLs and to manage the schema information in the Metastore.

Creating connectors, allowing for updatable tables and force recreate flag.