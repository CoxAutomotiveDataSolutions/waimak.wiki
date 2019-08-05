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

For example, to throw an exception when critical alerts occur you would configure the following:
```
spark.waimak.dataquality.alerters=exception
spark.waimak.dataquality.alerters.exception.alertOn=critical
```

### Slack alerter
This alerter sends an alert message to a Slack channel using a configured [webhook token](https://api.slack.com/incoming-webhooks#create_a_webhook) (everything after `https://hooks.slack.com/services/`).

You can set the token using the `spark.waimak.dataquality.alerters.slack.token` configuration parameter.

For example, to alert at warning level to Slack you would configure the following:
```
spark.waimak.dataquality.alerters=slack
spark.waimak.dataquality.alerters.slack.alertOn=warning
spark.waimak.dataquality.alerters.slack.token=*************
```

### Email alerter
The email alerter will send an alert one or more email addresses, and takes the following configuration settings:

| Parameter                                        | Default | Required | Purpose                                                         |
|--------------------------------------------------|---------|----------|-----------------------------------------------------------------|
| `spark.waimak.dataquality.alerters.email.to`       | Empty   | No       | Comma-separated list of 'to' destination addresses              |
| `spark.waimak.dataquality.alerters.email.cc`       | Empty   | No       | Comma-separated list of 'cc' destination addresses              |
| `spark.waimak.dataquality.alerters.email.bcc`      | Empty   | No       | Comma-separated list of 'bcc' destination addresses             |
| `spark.waimak.dataquality.alerters.email.from`     | None    | No       | From address in email message                                   |
| `spark.waimak.dataquality.alerters.email.host`     | N/A     | Yes      | Hostname/address of email server                                |
| `spark.waimak.dataquality.alerters.email.port`     | 25      | No       | Port of email server                                            |
| `spark.waimak.dataquality.alerters.email.auth`     | False   | No       | Whether to use authentication to email server                   |
| `spark.waimak.dataquality.alerters.email.starttls` | True    | No       | Whether to enable starttls when communicating with email server |
| `spark.waimak.dataquality.alerters.email.user`     | None    | No       | Username to use if authentication enabled                       |
| `spark.waimak.dataquality.alerters.email.pass`     | None    | No       | Password to use if authentication enabled                       |

For example, to configure alerts to go via email at critical level to the email server `smtp.example.com` to `user@example.com` you would configure the following:
```
spark.waimak.dataquality.alerters=email
spark.waimak.dataquality.alerters.email.alertOn=critical
spark.waimak.dataquality.alerters.email.to=user@example.com
spark.waimak.dataquality.alerters.email.host=smtp.example.com
```

## Checks
Checks are used to configure which data quality checks are actually performed against labels. The checks on each label are configured separately, and each label can have multiple checks.

To add checks to labels, you first configure the list of labels to run checks against:
```
spark.waimak.dataquality.deequ.labelsToMonitor=label1,label2
```

Then configure the list of checks to run against each label:
```
spark.waimak.dataquality.deequ.labels.label1.checks=completenessCheck
spark.waimak.dataquality.deequ.labels.label2.checks=completenessCheck,uniquenessCheck
```

Then configure each check for each label:
```
spark.waimak.dataquality.deequ.labels.label1.completenessCheck.columns=col1
spark.waimak.dataquality.deequ.labels.label1.completenessCheck.warningThreshold=0.8
spark.waimak.dataquality.deequ.labels.label2.completenessCheck.columns=col2
spark.waimak.dataquality.deequ.labels.label2.completenessCheck.warningThreshold=0.9
spark.waimak.dataquality.deequ.labels.label2.uniquenessCheck.columns=col1
```

There are currently four built-in checks you can use via the configuration extension:
* [Completeness Check](#completeness-check) for monitoring null values in records
* [Uniqueness Check](#uniqueness-check) for monitoring the uniqueness of values in a column
* [Latest Timestamp Check](#latest-timestamp-check) for monitoring the latest timestamp in a column
* [Generic SQL Check](#generic-sql-check) for building checks from any valid Spark SQL expression

**These pre-built checks only scratch the surface of the functionality available in Deequ, and you can leverage the full power of Deequ by using the [Deequ actions](data-quality#deequ) directly.**

### Completeness Check

### Uniqueness Check

### Latest Timestamp Check

### Generic SQL Check

## Example