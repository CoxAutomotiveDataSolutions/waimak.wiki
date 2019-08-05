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
The Deequ configuration extension provides a set of convenience configurations for adding data quality monitoring to labels on a Waimak flow using [Deequ actions](data-quality#deequ) underneath. The extension provides only a subset of the functionality available through the [Deequ actions](data-quality#deequ) directly, but abstracts away much of the complexity required when using the Deequ actions.

**If you require more complex functionality than the extension provides then you should use the Deequ actions directly.**

## Overview
*Before reading this page, it might be useful to read the [Data Quality](data-quality) page*.

The Deequ extension can be enabled using the following configuration value: `spark.waimak.dataflow.extensions=deequ`. To configure the extension you must configure both the alerters you wish to trigger when data quality checks fail and the checks themselves.

## Alerters
Alerters are invoked when a data quality check fails. They can be configured to alert at both _warning_ and _critical_ thresholds depending on how a check is configured.

In the configuration extension, multiple alerters can be configure to alert at different and overlapping thresholds. The alerters will be invoked in the order they are configured. For example, you can have warning alerts to only alert via email, but have critical alerts to alert via email and then throw an exception. Each check will get the same alerter configuration, and you must use the Deequ actions directly if your use-case requires each data check to have a different alerter configuration.

By default, there are three prepackaged alerters however they are loaded via `ServiceLoader` so you can provide your own:
* Exception alerter simply throws an exception in the application when invoked
* Slack alerter will send a message to a Slack channel using a supplied token
* Email alerter will send a message to one or more email addresses using the supplied SMTP configuration

You configure which alerters to use and the threshold each alerter should alert at in the following way:
```
spark.waimak.dataquality.alerters=email,exception
spark.waimak.dataquality.alerters.email.alertOn=warning,critical
spark.waimak.dataquality.alerters.exception.alertOn=critical
```
Each alerter may also need additional configuration.

### Exception alerter
This alerter simply throws an exception with the check message when triggered and requires no additional configuration.

### Slack alerter
This alerter sends an alert message to a Slack channel.



### Email alerter

## Checks

### Completeness Check

### Uniqueness Check

### Latest Timestamp Check

### Generic SQL Check

## Example