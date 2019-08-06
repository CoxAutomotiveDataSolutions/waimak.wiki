This page describes the capability of Waimak to monitor and alert on the data quality of your flows.

The general data quality functionality is described in [Data Quality Core](#data-quality-core), however data quality is best monitored using the [Deequ](#deequ) functionality that builds from the core functionality. The Deequ actions allow you to use the full capability of [Amazon Deequ](https://github.com/awslabs/deequ) in Waimak.

### Contents
Contents here

# Data Quality Core
The core data quality functionality in Waimak provides:
* implementations of alerters that handle alerts when a check fails
* a generic way of adding data quality checks onto Waimak labels on a flow

The **alerter functionality** is used throughout all data quality functionality in Waimak (e.g. in Deequ) and alerters are constructed in the same way whether you are using Deequ actions or data quality actions.

In the case of **data quality checks**, you should aim to use the Deequ checks where possible as it requires much less work to implement checks and is highly optimised. It is possible to write data quality checks without using Deequ, and this is briefly shown in the [Generic Actions](#generic-actions) section.

## Alerters

### Exception alerter

### Slack alerter

### Email alerter

### Custom alerter
mention service

## Generic Actions
Use deequ, possible to write your own checks as last resort

# Deequ
Link to deequ, mention configuration extension for simplified version, mention alerters above, provided

## Deequ Actions

### Add Checks

### Set Metrics Repository

## Example
