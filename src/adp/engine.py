"""Spec-driven PySpark engine: raw -> typed, validated, deduplicated, partitioned Parquet.

Bad rows are never dropped silently. Every input row ends up in exactly one of
`curated/` (Parquet) or `quarantine/` (JSON lines with the reasons), and the run fails
if input_rows != curated_rows + quarantined_rows.
"""
import json
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


class SchemaError(RuntimeError):
    pass


class ReconciliationError(RuntimeError):
    pass


def get_spark(app="adp", s3_endpoint=None, master="local[*]"):
    b = (SparkSession.builder.master(master).appName(app)
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC"))
    if s3_endpoint is not None:  # S3 / LocalStack access via the s3a connector
        b = (b.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
             .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
             .config("spark.hadoop.fs.s3a.path.style.access", "true"))
    return b.getOrCreate()


def read_raw(spark, path, spec):
    """Read the source with every column as a string so type errors are caught by us."""
    names = [c["name"] for c in spec["columns"]]
    if spec["format"] == "csv":
        df = spark.read.option("header", True).csv(path)
        missing = [n for n in names if n not in df.columns]
        if missing:
            raise SchemaError(f"columns missing from source: {missing}")
        return df.select(*names)
    schema = StructType([StructField(n, StringType(), True) for n in names])
    return spark.read.schema(schema).json(path)


def _rule_reason(rule):
    c = F.col(rule["column"])
    t = rule["type"]
    if t == "not_null":
        return F.when(c.isNull(), F.lit(f"null:{rule['column']}"))
    if t == "range":
        cond = F.lit(False)
        if rule.get("min") is not None:
            cond = cond | (c < F.lit(rule["min"]))
        if rule.get("max") is not None:
            cond = cond | (c > F.lit(rule["max"]))
        return F.when(c.isNotNull() & cond, F.lit(f"range:{rule['column']}"))
    if t == "allowed_values":
        return F.when(c.isNotNull() & ~c.cast("string").isin(*map(str, rule["values"])),
                      F.lit(f"not_allowed:{rule['column']}"))
    return F.when(c.isNotNull() & ~c.cast("string").rlike(rule["pattern"]),
                  F.lit(f"regex:{rule['column']}"))


def classify(raw, spec):
    """Return one DataFrame holding raw_* copies, typed columns, derived columns and `__reasons`."""
    df = raw
    reasons = []
    for col in spec["columns"]:
        n, t = col["name"], col["type"]
        df = df.withColumn(f"__raw_{n}", F.col(n))
        if t != "string":
            df = df.withColumn(n, F.col(n).cast(t))
            reasons.append(F.when(F.col(f"__raw_{n}").isNotNull() & F.col(n).isNull(),
                                  F.lit(f"cast_failed:{n}")))
        if col.get("nullable", True) is False:
            reasons.append(F.when(F.col(f"__raw_{n}").isNull(), F.lit(f"null:{n}")))
    for d in spec.get("derived", []):
        df = df.withColumn(d["name"], F.expr(d["expr"]))
    reasons += [_rule_reason(r) for r in spec.get("rules", [])]

    arr = F.array(*reasons) if reasons else F.array().cast("array<string>")
    df = df.withColumn("__reasons", F.filter(arr, lambda x: x.isNotNull()))

    key = spec.get("primary_key") or []
    if key:
        df = df.withColumn("__rid", F.monotonically_increasing_id())
        w = Window.partitionBy(*key).orderBy("__rid")
        good = df.where(F.size("__reasons") == 0).withColumn("__rn", F.row_number().over(w))
        dup = "duplicate:" + ",".join(key)
        good = good.withColumn("__reasons", F.when(F.col("__rn") > 1, F.array(F.lit(dup)))
                               .otherwise(F.col("__reasons"))).drop("__rn")
        bad = df.where(F.size("__reasons") > 0)
        df = bad.unionByName(good).drop("__rid")
    return df


def run_pipeline(spark, spec, input_path, out_dir):
    """Run one source end to end and return (and persist) a run report."""
    out = str(out_dir).rstrip("/")
    raw = read_raw(spark, input_path, spec)
    classified = classify(raw, spec).cache()

    names = [c["name"] for c in spec["columns"]]
    derived = [d["name"] for d in spec.get("derived", [])]
    clean = classified.where(F.size("__reasons") == 0).select(*names, *derived)
    quarantine = (classified.where(F.size("__reasons") > 0)
                  .select(*[F.col(f"__raw_{n}").alias(n) for n in names],
                          F.concat_ws(";", "__reasons").alias("_reasons")))

    n_in = raw.count()
    n_ok = clean.count()
    n_bad = quarantine.count()
    if n_in != n_ok + n_bad:
        raise ReconciliationError(f"{n_in} rows in, but {n_ok} curated + {n_bad} quarantined")

    writer = clean.write.mode("overwrite")
    if spec.get("partition_by"):
        writer = writer.partitionBy(*spec["partition_by"])
    writer.parquet(f"{out}/curated/{spec['source_name']}")
    if n_bad:
        quarantine.write.mode("overwrite").json(f"{out}/quarantine/{spec['source_name']}")

    by_reason = {}
    for row in (classified.where(F.size("__reasons") > 0)
                .select(F.explode("__reasons").alias("r")).groupBy("r").count().collect()):
        by_reason[row["r"]] = row["count"]

    report = {
        "source": spec["source_name"],
        "input_rows": n_in,
        "curated_rows": n_ok,
        "quarantined_rows": n_bad,
        "quarantine_ratio": round(n_bad / n_in, 4) if n_in else 0.0,
        "quarantine_reasons": dict(sorted(by_reason.items())),
        "reconciled": True,
    }
    if "://" not in out:
        Path(out).mkdir(parents=True, exist_ok=True)
        (Path(out) / f"report_{spec['source_name']}.json").write_text(json.dumps(report, indent=2))
    classified.unpersist()
    return report
