# Fabric notebook source


# CELL ********************

"""Full-refresh PySpark load for customer_feedback_fact.

Run after the Gold dimensions and dim_vehicle_instance are loaded.
Run after sales_fact and service_fact.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


GOLD = "lh_gold_data.gold"
BRONZE = "lh_bronze_data.bronze"


surveys = spark.table(f"{BRONZE}.customer_survey").alias("s")
answers = spark.table(f"{BRONZE}.customer_survey_answer").alias("a")
response_window = Window.partitionBy(F.col("s.survey_id")).orderBy(
    F.col("a.answered_at").desc_nulls_last(),
    F.col("a.survey_answer_id").desc_nulls_last(),
)
ranked_responses = (
    surveys
    .join(answers, F.col("a.survey_id") == F.col("s.survey_id"), "inner")
    .where(
        (F.upper(F.trim(F.col("s.response_status"))) == "COMPLETED")
        & (F.upper(F.trim(F.col("s.record_status"))) == "ACTIVE")
        & (F.col("s.is_test_record") == F.lit(False))
        & (F.upper(F.trim(F.col("a.answer_status"))) == "ANSWERED")
        & (F.upper(F.trim(F.col("a.record_status"))) == "ACTIVE")
        & F.col("a.score_value").between(1, 10)
    )
    .withColumn("row_num", F.row_number().over(response_window))
    .select(
        F.col("s.survey_id").alias("survey_id"),
        F.col("s.customer_id").alias("customer_id"),
        F.col("s.feedback_type").alias("feedback_type"),
        F.col("s.sales_id").alias("sales_id"),
        F.col("s.service_id").alias("service_id"),
        F.col("s.responded_at").alias("responded_at"),
        F.col("a.score_value").alias("score_value"),
        F.col("a.answered_at").alias("answered_at"),
        F.col("row_num").alias("row_num"),
    )
    .alias("r")
)
customer_feedback = (
    ranked_responses
    .join(
        spark.table(f"{GOLD}.dim_date").alias("feedback_dt"),
        F.col("feedback_dt.full_date") == F.to_date(F.col("r.responded_at")),
        "inner",
    )
    .join(
        spark.table(f"{GOLD}.dim_customer").alias("c"),
        F.col("c.customer_id") == F.col("r.customer_id"),
        "inner",
    )
    .join(
        spark.table(f"{GOLD}.sales_fact").alias("sf"),
        F.col("sf.sale_id") == F.col("r.sales_id"),
        "left",
    )
    .join(
        spark.table(f"{GOLD}.service_fact").alias("sv"),
        F.col("sv.service_id") == F.col("r.service_id"),
        "left",
    )
    .where(
        (F.col("r.row_num") == 1)
        & (
            (
                (F.upper(F.trim(F.col("r.feedback_type"))) == "SALES")
                & F.col("r.sales_id").isNotNull()
                & F.col("r.service_id").isNull()
                & F.col("sf.sale_id").isNotNull()
            )
            | (
                (F.upper(F.trim(F.col("r.feedback_type"))) == "SERVICE")
                & F.col("r.service_id").isNotNull()
                & F.col("r.sales_id").isNull()
                & F.col("sv.service_id").isNotNull()
            )
        )
    )
    .select(
        F.col("r.survey_id").alias("survey_id"),
        F.col("feedback_dt.date_key").alias("date_key"),
        F.col("r.customer_id").alias("customer_id"),
        F.initcap(F.lower(F.trim(F.col("r.feedback_type")))).alias(
            "feedback_type"
        ),
        F.col("r.sales_id").alias("sales_id"),
        F.col("r.service_id").alias("service_id"),
        F.col("r.score_value").alias("satisfaction_score"),
    )
)

(
    customer_feedback.select(
        'survey_id',
        'date_key',
        'customer_id',
        'feedback_type',
        'sales_id',
        'service_id',
        'satisfaction_score',
    )
    .write.mode("overwrite")
    .saveAsTable(f"{GOLD}.customer_feedback_fact")
)
