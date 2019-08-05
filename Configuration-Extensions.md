Configuration extensions are additional behaviours that can be configured on a flow by setting Spark configuration values. There are currently two configuration extensions available in Waimak:
* `cacheasparquet` extension used for caching labels without calling the explicit `cacheAsParquet` action on a label
* `deequ` extension used for setting Deequ monitoring an alerts on a label without using the explicit [Deequ actions](data-quality#deequ)

# Cache As Parquet extension