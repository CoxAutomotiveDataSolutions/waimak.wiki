This page describes the initial steps for getting a basic Waimak application up and running. It is assumed you know the concepts behind Waimak, therefore please read the [Introduction and High Level Concepts](Introduction-and-High-Level-Concepts) page before beginning.

# Importing Waimak
Waimak is published in Maven Central and will be available to use by all POM-compatible build tools and applications: [Maven Central](https://search.maven.org/search?q=g:com.coxautodata).

Waimak consists of a number of modules. Core functionality is provided by the `waimak-core_2.11` module name, however a complete list of all the Waimak modules and the functionality they provide is given in the [Project `README.md`](https://github.com/CoxAutomotiveDataSolutions/waimak/blob/develop/README.md#importing-waimak).

Waimak uses a concept of _bring your own Spark version_ to handle the Spark dependency, meaning that Waimak is not dependent on any particular version or release of Apache Spark. This allows a user to pick a version of Spark they wish to use for their application and Waimak will typically be happy to use this version. Waimak achieves this by marking it's Spark dependency as [optional](https://maven.apache.org/guides/introduction/introduction-to-optional-and-excludes-dependencies.html). Waimak should be compatible against any version and distribution of Spark <= 2.2 however the list of currently tested versions can be found under the profile section in the [Waimak POM](https://github.com/CoxAutomotiveDataSolutions/waimak/blob/develop/pom.xml#L80).

SBT, Spark shell, bring your own Spark version.

You can import Waimak into your Maven project by adding the following dependency to your POM:
```xml
        <dependency>
            <groupId>com.coxautodata</groupId>
            <artifactId>waimak-core_2.11</artifactId>
            <version>${waimak.version}</version>
        </dependency>
```

# Defining and Running a Flow

## Creating a Flow

## Adding Actions

## Executing a Flow

# Where To Go Next