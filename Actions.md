Waimak comes with a large set of predefined actions to help build complex Spark flows. You should be able to define the majority of your flows using combinations of actions found below.

All of the actions on this page will be present on a `SparkDataFlow` object after using the following import:
```scala
import com.coxautodata.waimak.dataflow.spark.SparkActions._
```

# Action Concepts
The definitions of the actions are straightforward, however there are a couple of concepts to be aware of when using them:
 
## Immutable Labels
The data underneath each label is designed to be immutable (should not change), and each transformation on the data should produce a new label. Whilst it is technically possible to transform an existing label without producing a new label [using Interceptors](#interceptors), their use should be restricted to debugging and specific use-cases. There is no performance penalty for defining multiple intermediary labels instead of a single label.

## Snapshotting
The open and write actions use an optional concept of _snapshotting_, a simple folder structure concept used to update entire data-sets without losing previous data-set history.

For example, given a table `table1`, every time we write out the label we would use an increasing timestamp for the snapshot folder:
```plaintext
/path/to/tables/table1/snapshot_key=2018_02_12_10_59_21
/path/to/tables/table1/snapshot_key=2018_02_13_10_00_09
```

Using this technique we can update the data for a given label whilst leaving the option for rollback or exploring historic snapshots available. Snapshotting is supported by [Opening Labels](#opening-labels), [Writing Labels](#writing-labels) and [Staging and Committing Labels](#staging-and-committing-labels).

# Action Definitions
This sections details and shows examples of most of the preexisting actions within Waimak. Advanced Actions can be found on the [Advanced Actions](Advanced-Actions) page.

## Opening Labels
The actions in this section deal with opening Datasets on a flow. They take no input labels and produce output labels.
### Opening CSVs

### Opening Parquets

### Opening Hive/Impala Tables

### Generic open actions

## Transform

## Interceptors

## Writing Labels

### Staging and Committing Labels