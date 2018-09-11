## Introduction
Welcome to Waimak, a library which aims to abstract the more complex parts of Spark application development (such as orchestration) away from the business logic. 

The core idea behind Waimak is that data pipelines are, fundamentally, a collection of interdependent units of business logic (a unit of logic being, for example, _join table x to table y_). 

As an example, many organisations have relational data, and in order to provide any meaningful analysis/reports/dashboards from this data they first need to create data sets which answer the questions the business cares about, through joins/calculations/aggregations etc. 

You might first want to perform some cleanup on the raw tables, then create the joined-up datasets, and surface (e.g. as Hive tables) all of the cleaned-up tables in addition to the created datasets.

For example, a data pipeline make look something like the following:
![](https://user-images.githubusercontent.com/7922346/45351288-bd9db880-b5ad-11e8-8a00-6c8afb2d196d.png)


