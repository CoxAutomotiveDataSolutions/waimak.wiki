Waimak comes with a large set of predefined actions to help build complex Spark flows. You should be able to define the majority of your flows using combinations of actions found below.

All of the actions on this page will be present on a `SparkDataFlow` object after using the following import:
```scala
import com.coxautodata.waimak.dataflow.spark.SparkActions._
```

# Action Concepts
The definitions of the actions are straightforward, however there are a couple of concepts to be aware of when using them:

## Labels as Path
A common concept in Waimak is to have labels form part of the underlying path when written to storage. For example, given tables `table1` and `table2` and base path of `/tables` it is advisable to write the data for the two tables out in the following structure:
```plaintext
table1: /tables/table1
table2: /tables/table2
```
Using this approach allows for multiple labels to be read or written using a single actions requiring only a common base path and list of labels to operate on.

You can override this behaviour when opening labels by using the `openFileCSV` and `openFileParquet` actions to open direct paths.

You can control the name of the output labels using in the paths when writing labels by using the `alias` action.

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
There are two actions for opening CSVs. In both cases you can path an optional options `Map` to pass custom reader options to Spark (see [DataFrameReader](https://spark.apache.org/docs/2.2.0/api/java/org/apache/spark/sql/DataFrameReader.html#csv-scala.collection.Seq-)).

**Opening a single label from a direct path or glob:**
 ```scala
/**
      * Open a CSV file based on a complete path
      *
      * @param path    Complete path of the CSV file(s) (can include glob)
      * @param label   Label to attach to the dataset
      * @param options Options for the DataFrameReader
      * @return
      */
    def openFileCSV(path: String,
                    label: String, 
                    options: Map[String, String] = Map("header" -> "true", "inferSchema" -> "true")): SparkDataFlow
```
For example, you would open a single CSV file with path `/files/1.csv` as label `table1` using the flowing action invocation:
```scala
flow.openFileCSV("/files/1.csv", "table1")
```

And you would open all CSVs in folder `/files` as label `allfiles` but with a custom separator `|` by using the following action invocation:
```scala
flow.openFileCSV("/files/*.csv", "allfiles",  Map("header" -> "true", "inferSchema" -> "true", "sep" -> "|"))
```

**Opening multiple CSVs as multiple labels using [Labels as Paths](#labels-as-path):**

### Opening Parquets

### Opening Hive/Impala Tables

### Generic open actions

## Transform

## Interceptors

## Writing Labels

### Staging and Committing Labels