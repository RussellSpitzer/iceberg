<!--
  - Licensed to the Apache Software Foundation (ASF) under one
  - or more contributor license agreements.  See the NOTICE file
  - distributed with this work for additional information
  - regarding copyright ownership.  The ASF licenses this file
  - to you under the Apache License, Version 2.0 (the
  - "License"); you may not use this file except in compliance
  - with the License.  You may obtain a copy of the License at
  -
  -   http://www.apache.org/licenses/LICENSE-2.0
  -
  - Unless required by applicable law or agreed to in writing,
  - software distributed under the License is distributed on an
  - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  - KIND, either express or implied.  See the License for the
  - specific language governing permissions and limitations
  - under the License.
  -->

# Spark validation cases

SQL scripts that run against the runtime jar of every supported Spark version. They show what a
Spark upgrade changes for users: a result that differs between versions needs a written reason.

Run them for one or more versions:

```
./gradlew -DsparkVersions=4.1,4.2 :iceberg-spark:iceberg-spark-validation:check
```

Add `-DvalidationCases='concurrent-.*'` to run only the cases whose names match.

## Cases

Each file in `src/integration/resources/cases` runs in its own session. A statement ends with `;` at
the end of a line and its result follows in lines that start with `-->`. A statement without a
result must succeed and return no rows. A result that changed in a later version starts with
`--> since`:

```
INSERT INTO t (id) VALUES (3);
--> error INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA
--> since 4.1: Spark fills columns missing from a v2 write with their default or null
```

* `${tmp}` is a directory of the case, and `LET name = query;` stores a value for `${name}`.
* `JAVA <step> <table> [OPTIONS (k=v)] [ON condition] [AS query];` uses the DataFrame, streaming or
  actions API. `JavaSteps` lists the steps.
* `CONCURRENTLY <statement>; <row-level command>;` commits the first statement after the second one
  read the table and before it writes.
* `-- application conf <key>=<value>` in the first lines starts a new Spark application for the case.
* `-- known issue: <text>` marks a result that is wrong today, with the GitHub issue if there is one.
  Update the case when it gets fixed.
* `EXPLAIN` keeps operator names and pushed filters. Errors keep their Spark error condition.
* File names, snapshot IDs, timestamps and file sizes are masked.

Services are mocked in the JVM of the test: `MockRestCatalog` is a REST catalog that records requests,
`MockKeyClient` a key service, `TrackingFileIO` finds streams that are left open, and `ForeignFiles`
writes files that Spark does not write itself.

`COVERAGE.md` maps the test classes of the newest Spark module to cases and lists what is left out.

## PySpark and Spark Connect

`python/validate.py` runs the same files through PySpark, checks the same results, and tests pandas and
Python functions with Iceberg tables. Install the matching `pyspark[connect]` with `pandas` first:

```
./gradlew -DsparkVersions=4.2 -DvalidationPython=venv/bin/python \
    :iceberg-spark:iceberg-spark-validation:validatePythonSpark42
```

`validateConnectSpark42` does the same through Spark Connect. Steps that need Java classes in the
test JVM are skipped and counted. Spark 3.5 needs Java 17 for this, because its Arrow version does not
work on Java 21. These tasks are not part of `check`.

## Adding a Spark version

1. Add the version to `knownSparkVersions`. This module picks it up from there.
2. Run with `-DsparkVersions=<new version>`. Every failure is a change in behavior.
3. Fix the ones that are bugs. For the rest, run with `-DvalidationUpdate=true`, which adds a `since`
   result with a `TODO`, and replace each `TODO` with the reason. A `TODO` fails the build.
