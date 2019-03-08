### Contents
- [Waimak Core](#waimak-core)
  * [Committing labels with Commit and Push](#committing-labels-with-commit-and-push)
    + [Creating commit groups with Commit](#creating-commit-groups-with-commit)
    + [Committing groups with Push](#committing-groups-with-push)
  * [Forcing action dependencies with Tag and Tag Dependency](#forcing-action-dependencies-with-tag-and-tag-dependency)
- [Waimak RDBM Ingestion](#waimak-rdbm-ingestion)
- [Waimak Storage](#waimak-storage)

# Waimak Core
The following actions are provided by `waimak-core` and can be imported with:
```scala
import com.coxautodata.waimak.dataflow.spark.SparkActions._
```

## Committing labels with Commit and Push
When running a complex data pipeline with multiple outputs you often only want to commit the outputs if all outputs were successful, preventing a partial or incomplete write. The Commit and Push actions are a way to solve this problem by creating a dependency on all labels grouped in a commit block using [Tags](#forcing-action-dependencies-with-tag-and-tag-dependency).

### Creating commit groups with Commit
During the flow definition you mark any outputs you wish to be committed on successful flow execution using the commit actions. If all outputs on the flow that were marked as stage and commit have been successfully generated then they will be committed to storage at once. If some of the Datasets failed to be generated then none of the labels will be committed.

The commit actions have the following behaviour: 
* You can add multiple labels at once to a commit group
* Calling commit with the same group will additional labels into the group
* You can create multiple commit groups
* A label can be present in multiple commit groups

The commit actions have the following definition:
```scala
  /**
    * Groups labels to commit under a commit name.
    * Can be called multiple times with same same commit name, thus adding labels to it.
    * There can be multiple commit names defined in a single data flow.
    *
    * By default, the committer is requested to cache the underlying labels on the flow before writing them out
    * if caching is supported by the data committer. If caching is not supported this parameter is ignored.
    * This behaviour can be disabled by setting the `spark.waimak.dataflow.cacheReusedCommittedLabels` parameter to false.
    */

  /**
    * @param commitName  name of the commit, which will be used to define its push implementation
    * @param partitions  list of partition columns for the labels specified in this commit invocation. It will not
    *                    impact labels from previous or following invocations of the commit with same commit name.
    * @param repartition to repartition the data
    * @param labels      labels added to the commit name with partitions config
    * @return
    */
  def commit(commitName: String, partitions: Seq[String], repartition: Boolean = true)(labels: String*): this.type

  /**
    * @param commitName  name of the commit, which will be used to define its push implementation
    * @param repartition how many partitions to repartition the data by
    * @param labels      labels added to the commit name with partitions config
    * @return
    */
  def commit(commitName: String, repartition: Int)(labels: String*): this.type

  /**
    * @param commitName name of the commit, which will be used to define its push implementation
    * @param labels     labels added to the commit name with partitions config
    * @return
    */
  def commit(commitName: String)(labels: String*): this.type
```

All the commit actions perform the same function, and they can be used interchangeably within and outside the same commit group. Depending on which specific action is used, they take a commit name that identifies the group all the labels will be added to, a list of columns to partition the output by, and optional repartition flag again used during the writing of the output, an optional integer to repartition the label by before it is written out, and a list of labels to add to this commit group. The `spark.waimak.dataflow.cacheReusedCommittedLabels` Boolean configuration parameter provides a hint to cache the underlying label on the flow (see [Cache as Parquet Action](Actions#cache-as-parquet-action)). By default this is set to `true`, but can be disabled by setting it to `false` (see [Configuration Parameters](Configuration-Parameters#waimak-core)).

For example, to commit `table1` and `table2` as a group and to commit `table2` and `table3` as a different group in the same flow you would call the following actions:
```scala
flow.commit("group1")("table1")
    .commit("group1")("table2") //This could also be grouped in the above commit action
    .commit("group2")("table2", "table3")
```

The commit action creates groups of labels on the flow, however to actually commit the labels (i.e. writing to storage) a push of the commit group must be called.

### Committing groups with Push
Once you have defined your groups of labels into commit groups, you need to use the push action to declare how a given commit group should be committed.

The push action has the following definition:
```scala
/**
    * Associates commit name with an implementation of a data committer. There must be only one data committer per one commit name.
    *
    */
  def push(commitName: String)(committer: DataCommitter): this.type
```
The action takes a commit group name (the name given during called to the commit action), and a `DataCommitter` object that provides the commit implementation. Each commit group can be associated with a different DataCommitter object.

**Committing labels as Parquet and optionally to a Metastore:**

The `ParquetDataCommitter` implementation of `DataCommitter` is provided by `waimak-core` and can be used to commit labels by writing them to storage as Parquet. It can also optionally create and update table definitions in an Hadoop Metastore if an `HadoopDBConnector` object is provided (see the [Hadoop Database Connectors](Hadoop-Database-Connectors) page).

The definition of `ParquetDataCommitter` is as follows:

```scala
case class ParquetDataCommitter(outputBaseFolder: String) extends DataCommitter {

  /**
    * Set a snapshot folder for this Parquet Committer
    */
  def withSnapshotFolder(folder: String): ParquetDataCommitter

  /**
    * Set a cleanup strategy for this Parquet Committer
    */
  def withCleanupStrategy(strategy: CleanUpStrategy[FileStatus]): ParquetDataCommitter

  /**
    * Configures a default implementation of a cleanup strategy based on dates encoded into snapshot folder name.
    *
    */
  def withDateBasedSnapshotCleanup(folderPrefix: String, dateFormat: String, numberOfFoldersToKeep: Int): ParquetDataCommitter

  /**
    * Sets new DB connector
    */
  def withHadoopDBConnector(con: HadoopDBConnector): ParquetDataCommitter
```

The constructor takes a base folder path into which all labels will be written. For example, given a base path of `/example/path/` and a label of `table1` the label will be written out to path `/example/path/table1`.

A snapshot folder can also be optionally given by using the `withSnapshotFolder` function (see [Snapshotting](Actions#snapshotting) on the [Actions](Actions) page). For example, given a snapshot folder of `snapshot_folder=2018_12_17_16_30_10` with a base path of `/example/path/` and a label of `table1` the label will be written out to path `/example/path/table1/snapshot_folder=2018_12_17_16_30_10`

As snapshot folders are append-only, the number of folders and therefore volume of data will increase on every commit. To clean up old snapshot folders the `withCleanupStrategy` function can be used to set a cleanup policy. The `CleanUpStrategy` type is defined as:
```scala
type CleanUpStrategy[T] = (TableName, InputSnapshots[T]) => SnapshotsToDelete[T]
```

It is a little involved to implement a cleanup strategy, therefore the `withDateBasedSnapshotCleanup` function is available to use as a predefined strategy. Given you have written your snapshots with a consistent timestamp format, this strategy will keep a configurable number of the most recent snapshot folders. This function takes a snapshot folder prefix (e.g. this will be `snapshot_folder` in the previous example), a snapshot timestamp format (a Java DateTime formatter pattern, e.g. this will be `yyyy_MM_dd_HH_mm_ss` in the above example),  and the number of snapshot folders to keep.

Finally, you can provide a Metastore connection object to create table schemas in a Hadoop Metastore once the Parquet files have been written. See the [Hadoop Database Connectors](Hadoop-Database-Connectors) page for more information on creating connection objects.

For example, to commit both labels `table1` and `table2` as Parquet to folder `/example/path/`, with a snapshot folder, a data-based cleanup policy and with table definitions in Hive you would do the following:
```scala
val connector = HiveSparkSQLConnector(SparkFlowContext(spark), "test_db")

flow.commit("commit1")("table1", "table2")
    .push("commit1")(
      ParquetDataCommitter("/example/path")
       .withSnapshotFolder("snapshot_folder=2018_12_17_16_30_10")
       .withDateBasedSnapshotCleanup("snapshot_folder", "yyyy_MM_dd_HH_mm_ss", 3)
       .withHadoopDBConnector(connector)
    )
```

## Forcing action dependencies with Tag and Tag Dependency
Dependencies between actions are by default calculated as a result of output and input labels. For example, given action `a` that outputs `table1` and action `b` that takes as input `table1` and as output `table2`, then `b` becomes dependent on `a`: `[a] -> table1 -> [b] -> table2`.  This means `a` must be executed before `b` can be executed, and Waimak will ensure the actions are executed in this order.

In some situations it is necessary to ensure one action runs after another action even though there is no dependency introduced with labels. For example, given a flow that writes Parquet files and then reads them back in the same flow, the following code may fail as there is no guarantee the write action will complete before the read action is started:
```scala
// This may fail
flow.writeParquet("/example/path")("table1")
    .openParquet("/example/path")("table1")
```

To create a dependency between the two actions and ensure the write completes before the read starts, tags can be used:
```scala
flow.tag("write_table1")(
      _.writeParquet("/example/path")("table1")
    )
    .tagDependency("write_table1")(
      _.openParquet("/example/path")("table1")
    )
```

In the above example, the `tag` action is used to mark a subflow with the `write_table1` tag. All actions within this subflow will be marked with the `write_table1` tag. Tag blocks can be nested and actions will be tagged with all the tags for which the action is currently inside.

The `tagDependency` action is then used to mark a subflow as dependent on a given tag. This means that all the actions within this tag dependency block are dependent on the provided tag and must wait for all actions marked with the provided tag to finish before any of them can be executed.

# Waimak RDBM Ingestion
To-do

# Waimak Storage
To-do