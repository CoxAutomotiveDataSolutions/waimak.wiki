Configuration extensions are additional behaviours that can be configured on a flow by setting Spark configuration values. There are currently two configuration extensions available in Waimak:
* `cacheasparquet` extension used for caching labels without calling the explicit `cacheAsParquet` action on a label
* `deequ` extension used for setting Deequ monitoring an alerts on a label without using the explicit [Deequ actions](data-quality#deequ)

Extensions are enabled by setting the `spark.waimak.dataflow.extensions` property. For example, to enable both the `cacheasparquet` and `deequ` extensions you would set the following:
```
spark.waimak.dataflow.extensions=cacheasparquet,deequ
```

Each extension then requires it's own configuration.

# Cache As Parquet extension
The `cacheasparquet` extension provides a simple way of requesting Waimak to cache specific or all labels on the flow. Underneath, Waimak will call the `cacheAsParquet` actions explicitly just before a flow is executes.

This extension is useful if you would like to test caching various labels for performance purposes without having to change your flow and recompile every time.

Specific labels

All

Check conf param reused

```
//Enable extension
spark.conf.set("spark.waimak.dataflow.extensions", cacheasparquet)
//Set labels to cache
spark.conf.set("spark.waimak.dataflow.extensions.cacheasparquet.cacheLabels", "purchases")
//Or cache all
spark.conf.set("spark.waimak.dataflow.extensions.cacheasparquet.cacheAll", true)
```

# Deequ extension