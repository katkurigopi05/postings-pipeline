# Databricks notebook source
# MAGIC %md
# MAGIC # Skill Demand 7-Day Moving Average
# MAGIC
# MAGIC Reads the exported `skill_demand_daily.parquet` mart, builds a complete daily
# MAGIC calendar spine per skill (filling quiet days with `0` postings so rolling
# MAGIC averages are not biased upward), computes a 7-day moving average per skill,
# MAGIC and writes the result to a Unity Catalog Delta table.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

# Notebook widgets allow the Asset Bundle job (or manual runs) to override paths.
dbutils.widgets.text(
    "input_path",
    "/Volumes/workspace/default/postings_exports/skill_demand_daily.parquet",
    "Input Parquet Path",
)
dbutils.widgets.text(
    "output_table",
    "workspace.default.skill_trends_7d",
    "Output Delta Table",
)

input_path = dbutils.widgets.get("input_path")
output_table = dbutils.widgets.get("output_table")

print(f"Reading daily skill demand from: {input_path}")
print(f"Target Delta table:              {output_table}")

# COMMAND ----------

daily_df = (
    spark.read.parquet(input_path)
    .select(
        F.col("posted_date").cast("date").alias("posted_date"),
        F.col("skill").cast("string").alias("skill"),
        F.col("posting_count").cast("long").alias("posting_count"),
        F.col("avg_salary_mid_usd").cast("double").alias("avg_salary_mid_usd"),
    )
)

row_count = daily_df.count()
print(f"Loaded {row_count} daily skill rows.")

if row_count == 0:
    raise ValueError(
        f"No rows found in {input_path}. Run `make produce`, `make load`, "
        "`make dbt-build`, and `make export` before uploading to Databricks."
    )

# COMMAND ----------

# Build a dense (skill, posted_date) spine across [min_date, max_date].
# Without this spine, rowsBetween(-6, 0) would average the last 7 *active* days
# rather than the last 7 *calendar* days whenever a skill had zero postings.
date_bounds = daily_df.agg(
    F.min("posted_date").alias("min_date"),
    F.max("posted_date").alias("max_date"),
)

calendar_dates = date_bounds.select(
    F.explode(
        F.sequence(
            F.col("min_date"),
            F.col("max_date"),
            F.expr("interval 1 day"),
        )
    ).alias("posted_date")
)

skills_df = daily_df.select("skill").distinct()
spine_df = skills_df.crossJoin(calendar_dates)

dense_daily_df = (
    spine_df.join(daily_df, on=["skill", "posted_date"], how="left")
    .withColumn("posting_count", F.coalesce(F.col("posting_count"), F.lit(0)))
)

# 7-calendar-day trailing window: current day plus previous 6 calendar days.
rolling_7d_window = (
    Window.partitionBy("skill")
    .orderBy("posted_date")
    .rowsBetween(-6, 0)
)

trends_df = (
    dense_daily_df.withColumn(
        "rolling_7d_total_postings",
        F.sum("posting_count").over(rolling_7d_window),
    )
    .withColumn(
        "rolling_7d_avg_postings",
        F.round(F.avg("posting_count").over(rolling_7d_window), 2),
    )
    .withColumn(
        "rolling_7d_avg_salary_usd",
        F.round(F.avg("avg_salary_mid_usd").over(rolling_7d_window), 2),
    )
    .select(
        "posted_date",
        "skill",
        "posting_count",
        "rolling_7d_total_postings",
        "rolling_7d_avg_postings",
        "avg_salary_mid_usd",
        "rolling_7d_avg_salary_usd",
    )
)

# COMMAND ----------

(
    trends_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(output_table)
)

print(f"Wrote {trends_df.count()} rows to Delta table {output_table}.")

# COMMAND ----------

# Preview the latest date's top trending skills by 7-day moving average.
latest_date = trends_df.agg(F.max("posted_date")).collect()[0][0]
display(
    trends_df.filter(F.col("posted_date") == F.lit(latest_date)).orderBy(
        F.desc("rolling_7d_avg_postings"),
        F.asc("skill"),
    )
)
