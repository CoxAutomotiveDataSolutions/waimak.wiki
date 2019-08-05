Configuration extensions are additional behaviours that can be configured on a flow by setting Spark configuration values. There are currently two configuration extensions available in Waimak:
* [`cacheasparquet` extension](#cache-as-parquet-extension) used for caching labels without calling the explicit `cacheAsParquet` action on a label
* [`deequ` extension](#deequ-extension) used for setting Deequ monitoring an alerts on a label without using the explicit [Deequ actions](data-quality#deequ)

Extensions are enabled by setting the `spark.waimak.dataflow.extensions` property. For example, to enable both the `cacheasparquet` and `deequ` extensions you would set the following:
```
spark.waimak.dataflow.extensions=cacheasparquet,deequ
```

Each extension then requires it's own configuration.

# Cache As Parquet extension
The `cacheasparquet` extension provides a simple way of requesting Waimak to cache specific or all labels on the flow. Underneath, Waimak will call the `cacheAsParquet` actions explicitly just before a flow is executed.

This extension is useful if you would like to test caching various labels for performance purposes without having to change your flow and recompile.

The extension lets you cache specific labels:
```
spark.waimak.dataflow.extensions.cacheasparquet.cacheLabels=table1,table2
```

Or cache all labels on the flow (use carefully!):
```
spark.waimak.dataflow.extensions.cacheasparquet.cacheAll=true
```

By default, a cache-as-Parquet action will only cache a label if it is used as input to more than one action (see `spark.waimak.dataflow.cacheOnlyReusedLabels` parameter in [Configuration Parameters](Configuration-Parameters#waimak-core)).

Putting it all together, to cache labels `table1` and `table2` you would configure the following:
```
spark.waimak.dataflow.extensions=cacheasparquet
spark.waimak.dataflow.extensions.cacheasparquet.cacheLabels=table1,table2
```

# Deequ extension