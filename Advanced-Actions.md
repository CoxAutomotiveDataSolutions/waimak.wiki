TBD

# Waimak Core
The following actions are provided by `waimak-core` and can be imported with:
```scala
import com.coxautodata.waimak.dataflow.spark.SparkActions._
```

## Committing labels with Commit and Push
When running a complex data pipeline with multiple outputs you often only want to commit the outputs if all outputs were successful, preventing a partial or incomplete write. The Commit and Push actions are a way to solve this problem by creating a dependency on all labels grouped in a commit block using [Tags](#forcing-label-dependencies-with-tag-and-tag-dependency).

### Creating commit groups with Commit
During the flow definition you mark any outputs you wish to be committed on successful flow execution using the commit action. If all outputs on the flow that were marked as stage and commit have been successfully generated then they will be committed to storage at once. If some of the Datasets failed to be generated then none of the labels will be committed.

The commit action has the following behaviour: 
* You can add multiple labels at once to a commit group
* Calling commit with the same group will additional labels into the group
* You can create multiple commit groups
* A label can be present in multiple commit groups

The commit action has the following definition:
```scala
  /**
    * Groups labels to commit under a commit name.
    * Can be called multiple times with same same commit name, thus adding labels to it.
    * There can be multiple commit names defined in a single data flow.
    *
    * @param commitName  name of the commit, which will be used to define its push implementation
    * @param partitions  list of partition columns for the labels specified in this commit invocation. It will not
    *                    impact labels from previous or following invocations of the commit with same commit name.
    * @param repartition to repartition the data
    * @param cacheLabels request the committer to cache the underlying labels on the flow before writing them out
    *                    if caching is supported by the data committer. If caching is not supported this parameter is ignored.
    * @param labels      labels added to the commit name with partitions config
    * @return
    */
  def commit(commitName: String, partitions: Seq[String] = Seq.empty, repartition: Boolean = true, cacheLabels: Boolean = true)(labels: String*): this.type
```

The action takes a commit name that identifies the group all the labels will be added to, an optional list of partitions to partition the output by, and optional repartition flag again used during the writing of the output, an optional cache labels boolean that provides a hint during to cache the underlying label on the flow (see [Cache as Parquet Action](Actions#cache-as-parquet-action)), and a list of labels to add to this commit group.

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

**Committing labels and Parquet and optionally to a Metastore:**
The `ParquetDataCommitter` implementation of `DataCommitter`


## Forcing label dependencies with Tag and Tag Dependency

Tags, Ingestion from RDBM, Azure Tables, Storage Layer