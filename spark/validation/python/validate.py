#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
"""Runs the validation cases through PySpark, with a classic session or with Spark Connect.

The cases and their expected results are the ones of the Java tests, so a difference is something
that only Python or Spark Connect users see. Steps that need the JVM are skipped and counted.
"""

import argparse
import datetime
import decimal
import gc
import math
import os
import re
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

# Python shows timestamps in the zone of the process, and workers need the same Python version
os.environ["TZ"] = "UTC"
os.environ["PYSPARK_PYTHON"] = sys.executable

import numpy
import pyspark
from py4j.java_gateway import is_instance_of
from pyspark import SparkContext
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parent.parent
CASES = ROOT / "src" / "integration" / "resources" / "cases"
PACKAGE = "org.apache.iceberg.spark.validation"

UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
MASKS = [
    (re.compile(r"\d{5}-\d+-" + UUID + r"(-\d+)?-\d{5}"), "<file>"),
    (re.compile(UUID), "<uuid>"),
    (re.compile(r"\b\d{16,19}\b"), "<id>"),
    (re.compile(r"\b1[789]\d{11}\b"), "<ms>"),
]
PLAN_NODE = re.compile(r"^[\s:+-]*(?:\*\s*(?:\(\d+\)\s*)?)?([A-Z]\w+)(.*)$")
SCAN_FILTERS = re.compile(r"\bfilters=(.*?), (?:runtimeFilters|groupedBy)=")
LET = re.compile(r"LET (\w+) = (.*)", re.DOTALL)
STEP = re.compile(
    r"JAVA (\w+) (\S+)(?:\s+OPTIONS \((.*?)\))?(?:\s+ON (.*?))?(?:\s+AS (.*))?", re.DOTALL
)
DECIMALS = decimal.Context(prec=38)
APPLICATION_CONF = re.compile(r"-- application conf (\S+)=(\S+)")

ICEBERG = "org.apache.iceberg.spark"
METASTORE = "jdbc:derby:memory:validation;create=true"

# steps that only read, so the case can go on without them
JVM_READS = {"requests", "fileHeaders", "listFiles", "metrics", "openStreams"}
# steps that change tables, so later results would differ without them
JVM_WRITES = {
    "action",
    "addColumn",
    "appendAvroEnums",
    "copyMetadata",
    "deleteWhereEqual",
    "writeFile",
}
# DataFrames that a case defines first and reads after the table changed
DEFINED = {}


class NeedsJvm(Exception):
    """Raised for a step without a Python equivalent."""

    def __init__(self, step, ends_case):
        super().__init__(step)
        self.ends_case = ends_case


def version_tuple(version):
    return tuple(int(part) for part in version.split(".")[:2])


def read_case(path, version):
    """Returns the statements of a case with the results expected for the version."""
    statements, sql, expected, applies = [], [], None, True
    for line in path.read_text().splitlines():
        if line.startswith("-->"):
            result = line[3:].strip()
            if result.startswith("since "):
                applies = version_tuple(result[6:].split(":")[0]) <= version_tuple(version)
                if applies:
                    expected.clear()
            elif applies:
                expected.append(result)
        elif not line.startswith("--"):
            sql.append(line)
            if line.endswith(";"):
                expected, applies = [], True
                statements.append(("\n".join(sql).strip()[:-1], expected))
                sql = []
    return statements


def application_conf(path):
    return dict(APPLICATION_CONF.findall(path.read_text()))


def java_double(value, digits):
    """Formats a number like Double.toString."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0:
        return "-0.0" if math.copysign(1, value) < 0 else "0.0"
    sign, mantissa, exponent = decimal.Decimal(digits).as_tuple()
    text = "".join(map(str, mantissa)).rstrip("0") or "0"
    point = len(mantissa) + exponent
    if 1e-3 <= abs(value) < 1e7:
        if point <= 0:
            body = "0." + "0" * -point + text
        else:
            body = text.ljust(point, "0")[:point] + "." + (text[point:] or "0")
    else:
        body = f"{text[0]}.{text[1:] or '0'}E{point - 1}"
    return ("-" if sign else "") + body


def java_time(value, always_seconds):
    text = value.strftime("%H:%M")
    if always_seconds or value.second or value.microsecond:
        text += value.strftime(":%S")
    if value.microsecond:
        micros = f"{value.microsecond:06d}"
        text += "." + (micros[:3] if micros.endswith("000") else micros)
    return text


def format_value(value, data_type):
    if value is None:
        return "null"
    if isinstance(data_type, T.StructType):
        return "{" + format_row(value, data_type).replace(" | ", ", ") + "}"
    if isinstance(data_type, T.ArrayType):
        return "[" + ", ".join(format_value(v, data_type.elementType) for v in value) + "]"
    if isinstance(data_type, T.MapType):
        entries = (
            format_value(k, data_type.keyType) + "=" + format_value(v, data_type.valueType)
            for k, v in value.items()
        )
        return "{" + ", ".join(sorted(entries)) + "}"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(data_type, T.FloatType):
        return java_double(value, str(numpy.float32(value)))
    if isinstance(data_type, T.DoubleType):
        return java_double(value, repr(value))
    if isinstance(data_type, T.DecimalType):
        return str(value.quantize(decimal.Decimal(1).scaleb(-data_type.scale), context=DECIMALS))
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    if isinstance(value, datetime.datetime):
        is_instant = isinstance(data_type, T.TimestampType)
        date = f"{value.year:04d}-{value.month:02d}-{value.day:02d}"
        return date + "T" + java_time(value, is_instant) + ("Z" if is_instant else "")
    return str(value)


def format_row(row, schema):
    return " | ".join(
        "<bytes>"
        if re.fullmatch(".*bytes(_count)?", field.name)
        else format_value(value, field.dataType)
        for value, field in zip(row, schema.fields)
    )


def plan_nodes(plan):
    nodes = []
    for line in plan.split("\n"):
        node = PLAN_NODE.match(line)
        if node and node.group(1) != "AdaptiveSparkPlan":
            filters = SCAN_FILTERS.search(node.group(2))
            nodes.append(node.group(1) + (f"[{filters.group(1)}]" if filters else ""))
    return " < ".join(nodes)


def error_line(error, tmp):
    """Describes an exception like the Java tests do, as far as Python knows its causes."""
    java_error = getattr(error, "_origin", None) or getattr(error, "java_exception", None)
    if java_error is None:
        return None
    root = java_error
    while java_error is not None:
        root = java_error
        if is_instance_of(SparkContext._gateway, java_error, "org.apache.spark.SparkThrowable"):
            condition = java_error.getErrorClass()
            if condition and condition != "STREAM_FAILED" and "_LEGACY_ERROR" not in condition:
                return "error " + condition
        java_error = java_error.getCause()
    message = root.getMessage()
    lines = ["null"] if message is None else str(message).splitlines()
    name = root.getClass().getSimpleName()
    return mask(f"error {name}: {lines[0] if lines else ''}".strip().replace(tmp, "${tmp}"))


def error_matches(expected, error, tmp):
    """Compares an exception with an expected error line.

    Spark Connect does not send the causes of an exception as objects, so the error condition or the
    message has to be part of the text there.
    """
    if len(expected) != 1 or not expected[0].startswith("error "):
        return False
    if expected[0] == error_line(error, tmp):
        return True
    message = mask(str(error).replace(tmp, "${tmp}"))
    name, separator, text = expected[0][6:].partition(":")
    return text.strip() in message if separator else f"[{name}]" in message


def mask(line):
    for pattern, replacement in MASKS:
        line = pattern.sub(replacement, line)
    return line


class Runner:
    def __init__(self, version, connect, jars, conf):
        self.version = version
        self.connect = connect
        # Spark Connect 3.5 only sends the outermost exception
        self.hides_causes = connect and version.startswith("3.5")
        self.root = tempfile.mkdtemp(prefix="validation")
        os.chdir(self.root)
        self.warehouse = os.path.join(self.root, "warehouse")
        builder = SparkSession.builder.master("local[2]")
        settings = {
            "spark.ui.enabled": "false",
            "spark.driver.host": "localhost",
            "spark.driver.extraClassPath": os.pathsep.join(jars),
            "spark.sql.session.timeZone": "UTC",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.extensions": f"{ICEBERG}.extensions.IcebergSparkSessionExtensions",
            "spark.sql.warehouse.dir": self.warehouse,
            "spark.sql.catalog.spark_catalog": f"{ICEBERG}.SparkSessionCatalog",
            "spark.sql.catalog.spark_catalog.type": "hive",
            "spark.sql.catalogImplementation": "hive",
            "spark.hadoop.javax.jdo.option.ConnectionURL": METASTORE,
            "spark.hadoop.datanucleus.schema.autoCreateAll": "true",
            "spark.hadoop.hive.metastore.schema.verification": "false",
            "spark.hadoop.iceberg.engine.hive.lock-enabled": "false",
            **conf,
        }
        if connect:
            with socket.socket() as free:
                free.bind(("localhost", 0))
                port = free.getsockname()[1]
            settings["spark.connect.grpc.binding.port"] = str(port)
            self.url = f"sc://localhost:{port}"
        for key, value in settings.items():
            builder = builder.config(key, value)
        if connect:
            # only starts the server, because the client looks for it on the default port
            from pyspark.sql.connect.session import SparkSession as ConnectSession

            ConnectSession._start_connect_server("local[2]", dict(settings))
        else:
            self.spark = builder.getOrCreate()

    def new_session(self, tmp):
        if self.connect:
            session = SparkSession.builder.remote(self.url).create()
            assert "connect" in type(session).__module__, "Not a Spark Connect session"
        else:
            session = self.spark.newSession()
            session._jvm.SparkSession.setActiveSession(session._jsparkSession)
        catalog = "spark.sql.catalog."
        settings = {
            "validation": "org.apache.iceberg.spark.SparkCatalog",
            "validation.catalog-impl": "org.apache.iceberg.inmemory.InMemoryCatalog",
            "files": "org.apache.iceberg.spark.SparkCatalog",
            "files.type": "hadoop",
            "files.warehouse": f"{tmp}/files",
            "rest": "org.apache.iceberg.spark.SparkCatalog",
            "rest.catalog-impl": PACKAGE + ".MockRestCatalog",
            "rest.uri": tmp,
            "rest.encryption.kms-impl": PACKAGE + ".MockKeyClient",
        }
        for key, value in settings.items():
            session.conf.set(catalog + key, value)
        session.conf.set("spark.sql.defaultCatalog", "validation")
        session.sql("CREATE NAMESPACE db")
        session.sql("USE db")
        return session

    def run_case(self, path):
        """Returns the number of checked and skipped statements and the differences."""
        tmp = tempfile.mkdtemp(dir=self.root)
        session = self.new_session(tmp)
        variables = {"tmp": tmp}
        statements = read_case(path, self.version)
        checked, problems = 0, []
        skipped = 0
        for index, (statement, expected) in enumerate(statements):
            for name, value in variables.items():
                statement = statement.replace("${" + name + "}", value)
            try:
                actual = self.run(session, statement, variables, tmp)
            except NeedsJvm as e:
                if e.ends_case:
                    skipped += len(statements) - index
                    break
                skipped += 1
                continue
            except Exception as e:  # any failure is a result to compare
                matches = error_matches(expected, e, tmp)
                if not matches and self.cannot_check(expected):
                    skipped += 1
                    continue
                checked += 1
                if not matches:
                    actual = error_line(e, tmp) or f"{type(e).__name__}: {str(e)[:300]}"
                    problems.append((statement, expected, [actual]))
                continue
            checked += 1
            if actual != expected:
                problems.append((statement, expected, actual))
        return checked, skipped, problems

    def cannot_check(self, expected):
        """Whether Spark Connect leaves out what is needed to compare an error."""
        if not self.connect or not expected or not expected[0].startswith("error "):
            return False
        return self.hides_causes or expected[0].endswith(": null")

    def run(self, session, sql, variables, tmp):
        if sql.startswith("CONCURRENTLY "):
            raise NeedsJvm("CONCURRENTLY", True)
        let = LET.fullmatch(sql)
        if let:
            frame = session.sql(let.group(2))
            variables[let.group(1)] = format_value(
                frame.collect()[0][0], frame.schema.fields[0].dataType
            )
            return []
        frame = run_step(session, sql) if sql.startswith("JAVA ") else session.sql(sql)
        if frame is None:
            return []
        rows = frame.collect()
        if sql.upper().startswith("EXPLAIN"):
            lines = [plan_nodes(rows[0][0])]
        else:
            schema = frame.schema
            lines = [format_row(row, schema) for row in rows]
        user = os.environ.get("USER") or os.popen("id -un").read().strip()
        lines = [
            mask(line.replace(tmp, "${tmp}").replace(self.warehouse, "${warehouse}")).replace(
                "Owner | " + user, "Owner | <user>"
            )
            for line in lines
        ]
        return [part.strip() for line in sorted(lines) for part in line.splitlines()]


def run_step(spark, statement):
    """The Python version of the steps in JavaSteps."""
    step = STEP.fullmatch(statement)
    name, table, options, condition, query = step.groups()
    if name == "metrics":
        # the metrics are only visible in the JVM, but the query can write
        spark.sql(query).collect()
    if name in JVM_READS or name in JVM_WRITES:
        raise NeedsJvm(name, name in JVM_WRITES)
    if name == "sleep":
        subprocess.run(["sleep", str(int(table) / 1000)], check=True)
        return None
    options = dict(option.split("=", 1) for option in re.split(r",\s*", options or "") if option)
    if name == "load":
        return spark.read.format("iceberg").options(**options).load(table)
    if name == "table":
        return spark.read.options(**options).table(table)
    if name == "stream":
        return run_stream(spark, table, options)
    if name == "foreachBatch":
        return run_foreach_batch(spark, table, options)
    if name == "catalog":
        return describe_with_catalog_api(spark, table)
    if name == "parameters":
        return run_with_parameters(spark, query, options)
    if name == "deleteFile":
        path = Path(table)
        path.unlink()
        path.with_name(f".{path.name}.crc").unlink(missing_ok=True)
        return None
    if name in ("define", "collect") and "connect" in type(spark).__module__:
        # a Spark Connect DataFrame is analyzed again each time it runs
        raise NeedsJvm(name + " with a fixed plan", False)
    if name == "collect":
        return DEFINED[table]

    frame = spark.sql(query)
    if name == "define":
        DEFINED[table] = frame
        return None
    mode = "overwrite" if options.get("mode", "").lower() == "overwrite" else "append"
    if name == "save":
        frame.write.format("iceberg").options(**options).mode(mode).save(table)
    elif name == "saveAsTable":
        frame.write.format("iceberg").options(**options).mode(mode).saveAsTable(table)
    elif name == "insertInto":
        frame.write.options(**options).mode(mode).insertInto(table)
    elif name == "mergeInto":
        if not hasattr(frame, "mergeInto"):
            raise NeedsJvm("DataFrame.mergeInto, new in PySpark 4.0", False)
        writer = frame.mergeInto(table, F.expr(condition))
        writer.whenMatched().updateAll().whenNotMatched().insertAll().merge()
    else:
        writer = frame.writeTo(table).options(**options)
        if name == "append":
            writer.append()
        elif name == "overwrite":
            writer.overwrite(F.expr(condition))
        elif name == "overwritePartitions":
            writer.overwritePartitions()
        elif name == "create":
            writer.using("iceberg").tableProperty("created-by", "java").partitionedBy(
                F.col(frame.columns[0])
            ).create()
        elif name == "replace":
            writer.using("iceberg").replace()
        elif name == "createOrReplace":
            writer.using("iceberg").createOrReplace()
        else:
            raise ValueError("Unknown step: " + name)
    return None


def run_stream(spark, source, options):
    target = options.pop("to", None)
    path = options.pop("path", None)
    checkpoint = options.pop("checkpoint")
    output_mode = options.pop("output-mode", "append")
    frame = spark.readStream.format("iceberg").options(**options).load(source)
    if output_mode == "complete":
        frame = frame.groupBy().count()
    writer = (
        frame.writeStream.format("iceberg")
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint)
        .option("fanout-enabled", "true")
        .trigger(availableNow=True)
    )
    query = writer.start(path) if path else writer.toTable(target)
    query.awaitTermination()
    return None


def run_foreach_batch(spark, source, options):
    target = options["to"]

    def merge(batch, batch_id):
        batch.createOrReplaceTempView("updates")
        batch.sparkSession.sql(
            f"MERGE INTO {target} t USING updates s ON t.id = s.id"
            " WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )

    frame = (
        spark.readStream.format("iceberg")
        .option("streaming-max-files-per-micro-batch", "1")
        .load(source)
    )
    writer = frame.writeStream.option("checkpointLocation", options["checkpoint"])
    writer.trigger(availableNow=True).foreachBatch(merge).start().awaitTermination()
    return None


def run_with_parameters(spark, sql, options):
    values = {key: int(value) if value.isdigit() else value for key, value in options.items()}
    if "1" in values:
        return spark.sql(sql, args=[values[str(i + 1)] for i in range(len(values))])
    return spark.sql(sql, args=values)


def describe_with_catalog_api(spark, table):
    exists = spark.catalog.tableExists(table)
    lines = ["exists: " + str(exists).lower()]
    if exists:
        lines.append("type: " + spark.catalog.getTable(table).tableType)
        for column in spark.catalog.listColumns(table):
            partition = str(column.isPartition).lower()
            lines.append(f"column: {column.name} {column.dataType}, partition {partition}")
    return spark.createDataFrame([Row(line=line) for line in lines])


def check_python_api(runner):
    """Checks what only Python has: pandas, Arrow and Python functions with Iceberg tables."""
    spark = runner.new_session(tempfile.mkdtemp(dir=runner.root))
    columns = "id BIGINT, data STRING, tags ARRAY<STRING>, d DECIMAL(9, 2)"
    spark.sql(f"CREATE TABLE t ({columns}) USING iceberg")
    rows = [
        Row(id=1, data="a", tags=["x", None], d=decimal.Decimal("1.50")),
        Row(id=2, data=None, tags=None, d=None),
    ]
    schema = spark.table("t").schema
    spark.createDataFrame(rows, schema).writeTo("t").append()
    checks = {"local rows": spark.table("t").orderBy("id").collect() == rows}

    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    pandas_frame = spark.table("t").select("id", "data").orderBy("id").toPandas()
    checks["toPandas"] = pandas_frame["id"].tolist() == [1, 2]

    double = F.udf(lambda value: value * 2, "bigint")
    spark.udf.register("py_double", lambda value: value * 2, "bigint")
    spark.table("t").select(double("id").alias("id"), "data", "tags", "d").writeTo("t").append()
    checks["function in a write"] = ids(spark) == [1, 2, 2, 4]
    spark.sql("DELETE FROM t WHERE py_double(id) = 8")
    checks["function in DELETE"] = ids(spark) == [1, 2, 2]
    spark.sql("UPDATE t SET id = py_double(id) WHERE id = 1")
    checks["function in UPDATE"] = ids(spark) == [2, 2, 2]
    spark.sql(
        "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = py_double(s.id)"
        " WHEN MATCHED THEN UPDATE SET id = 5"
    )
    checks["function in MERGE"] = ids(spark) == [5, 5, 5]

    def add_one(frames):
        for frame in frames:
            frame["id"] = frame["id"] + 1
            yield frame

    frame = spark.table("t").select("id", "data")
    frame.mapInPandas(add_one, "id bigint, data string").createOrReplaceTempView("m")
    spark.sql("INSERT INTO t (id, data, tags, d) SELECT id, data, NULL, NULL FROM m")
    checks["mapInPandas"] = ids(spark) == [5, 5, 5, 6, 6, 6]
    return checks


def ids(spark):
    return [row.id for row in spark.table("t").select("id").orderBy("id").collect()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", required=True, help="Iceberg runtime jar and the compiled tests")
    parser.add_argument("--connect", action="store_true", help="use Spark Connect")
    parser.add_argument("--cases", default=".*", help="regular expression for case names")
    parser.add_argument("--conf", action="append", default=[], help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.connect:
        # before 4.2 the client can deadlock when garbage collection runs inside a gRPC call
        gc.disable()

    conf = dict(entry.split("=", 1) for entry in args.conf)
    selected = [p for p in sorted(CASES.glob("*.sql")) if re.fullmatch(args.cases, p.stem)]
    jars = [str(Path(jar).resolve()) for jar in args.jars.split(os.pathsep)]
    runner = Runner(pyspark.__version__, args.connect, jars, conf)
    checked = skipped = failed = 0
    for path in selected:
        needed = application_conf(path)
        if needed and needed != conf:
            # settings that Spark only reads at startup need another process
            command = [sys.executable, __file__, "--jars", args.jars, "--cases", path.stem]
            command += ["--connect"] if args.connect else []
            command += [arg for key in needed for arg in ("--conf", f"{key}={needed[key]}")]
            sys.stdout.flush()
            inherited = ("SPARK_", "PYSPARK_GATEWAY")
            env = {k: v for k, v in os.environ.items() if not k.startswith(inherited)}
            failed += subprocess.run(command, check=False, env=env).returncode != 0
            continue
        case_checked, case_skipped, problems = runner.run_case(path)
        checked += case_checked
        skipped += case_skipped
        failed += len(problems)
        for statement, expected, actual in problems:
            print(f"{path.stem}: {statement}\n  expected: {expected}\n  actual:   {actual}")
    if not conf:
        for name, passed in check_python_api(runner).items():
            checked += 1
            failed += not passed
            if not passed:
                print(f"Python API: {name} returned other rows")
    mode = "Spark Connect" if args.connect else "PySpark"
    print(f"{mode} {pyspark.__version__}: {checked} checked, {skipped} skipped, {failed} differ")
    sys.stdout.flush()
    # open Spark Connect sessions would keep the process alive, and the JVM ends with it
    os._exit(1 if failed else 0)


if __name__ == "__main__":
    main()
