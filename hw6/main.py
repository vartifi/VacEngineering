import csv
import json
import os
import sqlite3
import sys
from pathlib import Path
from statistics import median

from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession, functions as F

HERE = Path(__file__).resolve().parent
LAKE = Path("/tmp/vac-hw6-lake")
BRONZE = "lake.bronze.vacancies"
SILVER = "lake.silver.vacancies"
GOLD = "lake.gold.salary_by_stack"
PHP = r"(^|[^a-z0-9])php([^a-z0-9]|$)"


def silver_layer(spark):
    rates = spark.read.csv(str(HERE / "rates.csv"), header=True).selectExpr(
        "currency", "CAST(published AS DATE) AS published",
        "CAST(rub_per_unit AS DOUBLE) AS rub_per_unit",
    )
    jobs = (
        spark.table(BRONZE).filter(F.lower("name").rlike(PHP)).selectExpr(
            "source", "try_cast(vacancy_id AS BIGINT) AS vacancy_id", "trim(name) AS name",
            "area", "try_cast(published_at AS DATE) AS published",
            "try_cast(snapshot_date AS DATE) AS snapshot_date",
            "key_skills", "salary_from", "salary_to",
            "try_cast(salary_from AS DOUBLE) AS lower_pay",
            "try_cast(salary_to AS DOUBLE) AS upper_pay",
            "upper(trim(currency)) AS currency", "try_cast(gross AS BOOLEAN) AS gross",
        )
        .join(F.broadcast(rates), ["currency", "published"], "left")
        .withColumn("parts", F.split(F.coalesce("key_skills", F.lit("")), ";"))
        .withColumn("clean", F.transform("parts", lambda x: F.lower(F.trim(x))))
        .withColumn("skills", F.array_sort(F.array_distinct(
            F.filter("clean", lambda x: x != "")
        )))
        .withColumn("rate", F.when(F.col("currency").isin("RUR", "RUB"), 1.0)
                    .otherwise(F.col("rub_per_unit")))
        .withColumn("amount", F.expr(
            "coalesce((lower_pay + upper_pay) / 2, lower_pay, upper_pay) * rate"
        ))
        .withColumn("net_rub", F.expr("""
            round(CASE WHEN gross THEN amount * 0.87
                 - greatest(amount - 5000000D / 12, 0D) * 0.02
                 ELSE amount END, 2)
        """))
    )

    # Без положительного ID и названия вакансию нельзя однозначно учесть.
    missing = (F.coalesce(F.col("vacancy_id"), F.lit(0)) <= 0) | (F.col("name") == "")
    # Будущая или нечитаемая дата искажает партицию по месяцу.
    wrong_date = F.col("published").isNull() | (F.col("published") > F.current_date())
    # Пустые элементы и повторы в списке не должны образовывать отдельный навык.
    wrong_skills = ((F.coalesce(F.trim("key_skills"), F.lit("")) != "")
                    & (F.size("clean") != F.size("skills")))
    # Некорректные границы, неизвестная валюта и выбросы не должны влиять на медиану.
    bad_salary = F.expr("""
        (salary_from IS NOT NULL AND (lower_pay IS NULL OR lower_pay <= 0))
        OR (salary_to IS NOT NULL AND (upper_pay IS NULL OR upper_pay <= 0))
        OR coalesce(lower_pay > upper_pay, false)
        OR ((salary_from IS NOT NULL OR salary_to IS NOT NULL)
            AND (gross IS NULL OR rate IS NULL OR net_rub IS NULL
                 OR net_rub NOT BETWEEN 10000D AND 2000000D))
    """)
    checked = (
        jobs.withColumn("missing", missing).withColumn("wrong_date", wrong_date)
        .withColumn("wrong_skills", wrong_skills).withColumn("bad_salary", bad_salary)
        .cache()
    )
    print("Контроль качества PHP", flush=True)
    checked.agg(
        F.count("*").alias("php"),
        F.count_if("missing").alias("id_or_title"),
        F.count_if("wrong_date").alias("date"),
        F.count_if("wrong_skills").alias("skills_fixed"),
        F.count_if("bad_salary").alias("salary_excluded"),
        F.count_if(F.col("amount").isNotNull() & ~F.col("currency").isin("RUR", "RUB")).alias("fx"),
        F.count_if(F.col("gross") & F.col("amount").isNotNull() & ~F.col("bad_salary")).alias("gross_to_net"),
    ).show()
    silver = checked.filter(~F.col("missing") & ~F.col("wrong_date")).select(
        "source", "vacancy_id", "name", "area", "published", "snapshot_date",
        F.trunc("published", "month").alias("published_month"), "skills", "currency",
        "gross", "lower_pay", "upper_pay",
        F.when(~F.col("bad_salary"), F.col("net_rub")).alias("net_rub"),
    )
    silver.writeTo(SILVER).partitionedBy("published_month").create()
    checked.unpersist()


def aggregate(jobs):
    jobs.createOrReplaceTempView("jobs")
    return jobs.sparkSession.sql("""
        WITH stacks AS (
            SELECT array(a) AS stack, net_rub FROM jobs
            LATERAL VIEW posexplode(skills) x AS i, a
            UNION ALL
            SELECT array(a, b), net_rub FROM jobs
            LATERAL VIEW posexplode(skills) x AS i, a
            LATERAL VIEW posexplode(skills) y AS j, b WHERE i < j
            UNION ALL
            SELECT array(a, b, c), net_rub FROM jobs
            LATERAL VIEW posexplode(skills) x AS i, a
            LATERAL VIEW posexplode(skills) y AS j, b
            LATERAL VIEW posexplode(skills) z AS k, c WHERE i < j AND j < k
        )
        SELECT size(stack) AS arity, stack, count(*) AS vacancies,
               count(net_rub) AS salary_count, round(median(net_rub), 2) AS median_net
        FROM stacks GROUP BY stack
    """)


def gold_version(stacks, threshold):
    return stacks.withColumn(
        "median_net", F.when(F.col("salary_count") >= threshold, F.col("median_net"))
    )


def hw3_salaries(rows):
    sample = []
    for row in rows:
        path = HERE.parent / "hh" / f"{row.vacancy_id}.json"
        salary = json.loads(path.read_bytes()).get("salary")
        if not salary or salary["currency"] != "RUR" or row.net_rub is None:
            continue
        limits = [float(salary[key]) for key in ("from", "to")
                  if salary[key] is not None and float(salary[key]) > 0]
        if limits:
            sample.append((set(row.skills), sum(limits) / len(limits), row.net_rub))
    return sample


def compare_salaries(sample, stacks):
    print("Те же вакансии с рублёвой зарплатой: стек, число зарплат, HW3, HW6 на руки")
    for stack in stacks:
        values = [(old, net) for skills, old, net in sample if set(stack) <= skills]
        old, net = zip(*values) if values else ([], [])
        print(" + ".join(stack), len(values),
              median(old) if len(old) >= 5 else None, median(net) if len(net) >= 5 else None)


def compare_hw3(spark, reference):
    ids = [(int(path.stem),) for path in (HERE.parent / "hh").glob("*.json")]
    overlap = (
        spark.table(SILVER).filter(F.col("source") == "hh")
        .join(spark.createDataFrame(ids, ["vacancy_id"]), "vacancy_id", "left_semi")
        .cache()
    )
    print(f"Пересечение CSV с исходным набором HW3: {overlap.count()} PHP-вакансий")
    overlap_counts = {
        tuple(r.stack): r.vacancies for r in aggregate(overlap).select("stack", "vacancies").collect()
    }
    sample = hw3_salaries(overlap.select("vacancy_id", "skills", "net_rub").collect())
    overlap.unpersist()
    actual = spark.table(GOLD)
    for size in (1, 2, 3):
        with (reference / f"skills-{size}.csv").open(newline="", encoding="utf-8") as file:
            expected = {
                tuple(row[f"skill_{i}"] for i in range(1, size + 1)): int(row["vacancies"])
                for row in csv.DictReader(file)
            }
        subset = {stack: n for stack, n in overlap_counts.items() if len(stack) == size}
        print(f"\nРазмер {size}: различия частот на пересечении "
              f"{sum(expected.get(k, 0) != subset.get(k, 0) for k in expected.keys() | subset.keys())}")
        print("HW3:", list(expected.items())[:10])
        compare_salaries(sample, list(expected)[:10])
        print("HW6 (стек, вакансии, зарплаты, медиана):")
        for r in actual.filter(F.col("arity") == size).orderBy(F.desc("vacancies"), "stack").limit(10).collect():
            print(" + ".join(r.stack), r.vacancies, r.salary_count, r.median_net)


def main(source, reference):
    LAKE.mkdir()
    warehouse = (LAKE / "warehouse").as_uri()
    database = LAKE / "catalog.sqlite"
    with sqlite3.connect(database) as db:
        db.execute("PRAGMA journal_mode=WAL")
    catalog = load_catalog("lake", type="sql", uri=f"sqlite:///{database}", warehouse=warehouse)
    for namespace in ("bronze", "silver", "gold"):
        catalog.create_namespace(namespace)

    spark = (SparkSession.builder.master("local[4]").appName("HW6")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "Europe/Moscow")
             .config("spark.jars", os.environ["HW6_JARS"])
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "jdbc")
             .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{database}")
             .config("spark.sql.catalog.lake.warehouse", warehouse)
             .config("spark.sql.catalog.lake.cache-enabled", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw = spark.read.options(
            header=True, multiLine=True, escape='"', mode="FAILFAST",
        ).csv(str(source))
        raw.writeTo(BRONZE).tableProperty("write.format.default", "parquet").create()
        bronze = catalog.load_table("bronze.vacancies")
        print(f"Bronze: {spark.table(BRONZE).count()} строк, {len(bronze.schema().fields)} "
              "строковых колонок, Parquet")

        silver_layer(spark)
        print(f"Silver: {spark.table(SILVER).count()} вакансий")
        spark.table(SILVER + ".partitions").select("partition", "record_count").orderBy("partition").show()

        stacks = aggregate(spark.table(SILVER)).cache()
        gold_version(stacks, 30).writeTo(GOLD).create()
        compare_hw3(spark, reference)
        spark.sql(f"ALTER TABLE {GOLD} CREATE TAG hw3")
        table = catalog.load_table("gold.salary_by_stack")
        print(f"\nМетка hw3: {table.snapshot_by_name('hw3').snapshot_id}")

        gold_version(stacks, 10).writeTo(GOLD).overwrite(F.lit(True))
        stacks.unpersist()
        print("История снапшотов Gold")
        spark.table(GOLD + ".snapshots").select(
            "committed_at", "snapshot_id", "parent_id", "operation"
        ).orderBy("committed_at").show(truncate=False)
        tagged = spark.sql(f"SELECT * FROM {GOLD} VERSION AS OF 'hw3'").alias("old")
        current = spark.table(GOLD).alias("new")
        print("Сравнение версий по размерам стеков")
        tagged.join(current, ["arity", "stack"], "full").groupBy("arity").agg(
            F.count("*").alias("stacks"),
            F.count("old.median_net").alias("median_30"),
            F.count("new.median_net").alias("median_10"),
            F.count_if(F.col("old.median_net").isNull() & F.col("new.median_net").isNotNull()).alias("added"),
            F.count_if(~F.col("old.vacancies").eqNullSafe(F.col("new.vacancies"))).alias("count_changed"),
            F.count_if(F.col("old.median_net").isNotNull()
                       & ~F.col("old.median_net").eqNullSafe(F.col("new.median_net"))).alias("old_median_changed"),
        ).orderBy("arity").show()
        print("Примеры сквозного чтения двух версий")
        tagged.join(current, ["arity", "stack"]).filter(
            F.col("old.median_net").isNull() & F.col("new.median_net").isNotNull()
        ).select("arity", "stack", "new.salary_count",
                 F.col("old.median_net").alias("median_30"),
                 F.col("new.median_net").alias("median_10")
                 ).orderBy("arity", F.desc("salary_count"), "stack").show(6, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
