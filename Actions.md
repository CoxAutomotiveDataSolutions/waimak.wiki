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

# Action Definitions
## Opening Labels
The actions in this section deal with opening Datasets on a flow. They take no input labels and produce output labels.
### Opening CSVs

### Opening Parquets

### Opening Hive/Impala Tables

### Generic open actions

## Transform

## Interceptors

## Write

### Stage and commit actions