Loading a CSV is perhaps the one operation that unifies everybody who ever works with data.

David Asboth [11:35 AM]
@here does anyone know the syntax for `.openCSV` in Waimak? Trying things like `.openCSV(path)(label_name)` but doesn't seem to like it


Shaun McGirr [11:51 AM]
hm have not done it in waimak
is it in any of the documentation from MC?


Artis Lismanis [11:52 AM]
val flow = Waimak.sparkFlow(spark)
       .openCSV(basePath)("csv_1", "csv_2")
       .show("csv_1")
       .show("csv_2")
this is what we use in Waimak test code
This is from the code on Github, don't know if this aligns with what's the latest used internally


David Jalon [11:58 AM]
What error do you get?
If I remember this correctly path is an object.
That object needs to be instantiated beforehand.
But wait for Alex, he is the expert.


Alex Bush [12:10 PM]
There are two actions:


Artis Lismanis [12:10 PM]
This works for me. The label effectively needs to be your CSV file name.
Untitled 
%livy2
// Required imports
import com.coxautodata.waimak.dataflow.Waimak
import com.coxautodata.waimak.dataflow.spark.SparkActions._
// Initialise basic Waimak objects
val executor = Waimak.sparkExecutor()
val emptyFlow = Waimak.sparkFlow(spark)
val inputPath = "/data/dev/bi/eacost/ea/ea"
// Add actions to the flow
val basicFlow = emptyFlow.openCSV(inputPath)("72813607_Detail_2017_11.csv").alias("72813607_Detail_2017_11.csv", "datadump").show("datadump")
// Run the flow
executor.execute(basicFlow)
Collapse 


Alex Bush [12:10 PM]
```/**
      * Open a CSV file based on a complete path
      *
      * @param path    Complete path of the CSV file(s) (can include glob)
      * @param label   Label to attach to the dataset
      * @param options Options for the DataFrameReader
      * @return
      */
    def openFileCSV(path: String, label: String, options: Map[String, String] = Map("header" -> "true", "inferSchema" -> "true")): SparkDataFlow = {
      openBase(sparkDataFlow, label)(applyOpenDataFrameReader andThen applyReaderOptions(options) andThen applyOpenCSV(path))
    }```
The one Artis posted needs to have a subdirectory the same name as label. The one I posted lets you provide a direct path, and give it whatever label you want
`options` parameter is optional :deal_with_it_parrot:


Artis Lismanis [12:14 PM]
Amended version to read the whole folder of CSVs
Untitled 
%livy2
​
// Required imports
import com.coxautodata.waimak.dataflow.Waimak
import com.coxautodata.waimak.dataflow.spark.SparkActions._
​
// Initialise basic Waimak objects
val executor = Waimak.sparkExecutor()
val emptyFlow = Waimak.sparkFlow(spark)
​
val inputPath = "/data/dev/bi/eacost/ea"
​
// Add actions to the flow
val basicFlow = emptyFlow.openCSV(inputPath)("ea").alias("ea", "datadump").show("datadump")
​
// Run the flow
executor.execute(basicFlow)
Collapse 
Now your structuring of EA data makes sense, @alex

Alex Bush [12:17 PM]
We need docs :sad_parrot:

David Asboth [12:17 PM]
Yes please! :wink:
OK so `openFileCSV` then, cool

Shaun McGirr [12:18 PM]
Can @David Jalon write some docs?

David Jalon [12:19 PM]
I also asked that

Alex Bush [12:19 PM]
For sure, listing actions etc should be okay and really helpful. Things like best practices will need some discussion

Shaun McGirr [12:22 PM]
But the actions can just be documented right on the github wiki, right?

Alex Bush [12:23 PM]
Yeh exactly, we should put as much docs stuff public as possible, nothing should really be business specific

David Asboth [12:23 PM]
Thanks @alex the `openFileCSV` is what I was after (needed literally one CSV rather than a folder with N files)

Artis Lismanis [12:26 PM]
https://github.com/CoxAutomotiveDataSolutions/waimak/blob/master/waimak-core/src/main/scala/com/coxautodata/waimak/dataflow/spark/SparkActions.scala
waimak-core/src/main/scala/com/coxautodata/waimak/dataflow/spark/SparkActions.scala
```
package com.coxautodata.waimak.dataflow.spark

import com.coxautodata.waimak.dataflow.{ActionResult, DataFlowEntities, DataFlowException}
import com.coxautodata.waimak.log.Logging
import com.coxautodata.waimak.metastore.HadoopDBConnector
import org.apache.hadoop.fs.Path
 Show more
CoxAutomotiveDataSolutions/waimakAdded by GitHub
This is where some of the more interesting functionality sits
some comments for functions already there + gives you method signatures

Shaun McGirr [12:27 PM]
Can I just copy-paste this conversation in to Github wiki?

David Jalon [12:30 PM]
This is more like a thread in a forum.

David Asboth [12:31 PM]
Who says GitHub documentation can't just be a screenshot of a Slack conversation?