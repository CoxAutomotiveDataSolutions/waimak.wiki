## Introduction
Welcome to Waimak, a library which aims to abstract the more complex parts of Spark application development (such as orchestration) away from the business logic. 

The core idea behind Waimak is that data pipelines are, fundamentally, a collection of interdependent units of business logic (a unit of logic being, for example, _join table x to table y_). 

As an example, many organisations have relational data, and in order to provide any meaningful analysis/reports/dashboards from this data they first need to create data sets which answer the questions the business cares about, through joins/calculations/aggregations etc. 

You might first want to perform some cleanup on the raw tables, then create the joined-up datasets, and surface (e.g. as Hive tables) all of the cleaned-up tables in addition to the created datasets.

For example, a data pipeline may look something like the following:

![](https://user-images.githubusercontent.com/7922346/45558891-e5ed1780-b838-11e8-92fe-1b4d0cfb9ae3.png)

#### Waimak for orchestration
Some steps (like cleaning up the raw tables) can be performed independently of each other, while others (like the joins) have a dependency on one or more previous steps. In an ideal world, we would like to be able to run the independent steps in parallel, and run ones with dependencies as soon as their dependent steps are finished.

This is not very easy to do! We could use a scheduling tool (such as Oozie) but tools like this have a major drawback; each bit of Spark logic is treated as a separate Spark application in YARN, and therefore needs its own Driver (which takes up one container in YARN). We can quickly end up in a situation where all of our containers are running Drivers and there aren't any left to actually do any work.

Waimak is an alternative for parallelising your Spark data pipelines, and leverages Spark's ability to submit actions from multiple threads, while only using one Driver. 

#### Waimak for quicker prototype-to-production
By abstracting the business logic away from more complicated aspects of Spark application development (such as orchestration), non-software-engineers e.g. business intelligence analysts and data scientists can get their business logic in a production-ready state much faster. In many data teams, business logic will get handed over to data engineers to productionise, as they are the specialists at writing code which maximises cluster utilisation. However, by using a framework written by data engineers which takes care of those things, the teams defining the business logic can write and own their production code.

## High Level Concepts (flows, actions and labels)
With Waimak, users think of their business logic as a complex data flow from the start: we call each unit of logic (e.g  _join table x to table y_) an **action**, with each action declaring **input labels** and **output labels** (dependencies). Waimak uses the declared input and output labels to build an execution DAG to ensure that each unit of logic gets executed as soon as its dependencies have run.

