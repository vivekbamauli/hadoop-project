"""
spark/jobs/gold_aggregations.py
Gold layer — Atlas sample_training collections
"""
from __future__ import annotations
import argparse
import sys
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parents[1]))
from utils.common import generate_run_id, get_logger, insert_audit_record, load_config, utcnow
from utils.spark_session import get_spark_session, stop_spark

log = get_logger("gold_aggregations")

def read_silver(spark, path):
    try:
        df = spark.read.parquet(path)
        if df.count() > 0:
            return df
        return None
    except Exception as e:
        log.warning("Could not read %s: %s", path, e)
        return None

def build_all_gold(spark, run_id, dag_id="manual", task_id="gold", report_date=None):
    cfg = load_config()
    start_time = utcnow()
    report_date = report_date or start_time.strftime("%Y-%m-%d")
    results = {}
    status = "SUCCESS"
    silver = cfg["hdfs"]["silver_path"]
    gold   = cfg["hdfs"]["gold_path"]

    tables = {
        "company_analytics": {
            "silver": f"{silver}/companies",
            "fn": lambda df: df.groupBy("category_code").agg(
                F.count("_id").alias("total_companies"),
                F.avg("number_of_employees").alias("avg_employees"),
                F.sum("number_of_employees").alias("total_employees")
            ).withColumn("pipeline_load_ts", F.current_timestamp())
        },
        "grade_analytics": {
            "silver": f"{silver}/grades",
            "fn": lambda df: df.groupBy("class_id").agg(
                F.count("student_id").alias("total_students"),
                F.countDistinct("student_id").alias("unique_students")
            ).withColumn("pipeline_load_ts", F.current_timestamp())
        },
        "route_analytics": {
            "silver": f"{silver}/routes",
            "fn": lambda df: df.groupBy("src_airport").agg(
                F.count("_id").alias("total_routes"),
                F.countDistinct("dst_airport").alias("unique_destinations"),
                F.avg("stops").alias("avg_stops")
            ).orderBy("total_routes", ascending=False
            ).withColumn("pipeline_load_ts", F.current_timestamp())
        },
        "trip_analytics": {
            "silver": f"{silver}/trips",
            "fn": lambda df: df.groupBy("usertype").agg(
                F.count("_id").alias("total_trips"),
                F.avg("tripduration").alias("avg_duration_secs"),
                F.max("tripduration").alias("max_duration_secs")
            ).withColumn("pipeline_load_ts", F.current_timestamp())
        },
        "zip_analytics": {
            "silver": f"{silver}/zips",
            "fn": lambda df: df.groupBy("state").agg(
                F.sum("pop").alias("total_population"),
                F.count("_id").alias("total_zip_codes"),
                F.avg("pop").alias("avg_zip_population")
            ).orderBy("total_population", ascending=False
            ).withColumn("pipeline_load_ts", F.current_timestamp())
        },
    }

    for table_name, cfg_t in tables.items():
        try:
            log.info("Building gold table: %s", table_name)
            df = read_silver(spark, cfg_t["silver"])
            if df is None:
                log.warning("No silver data for %s — skipping", table_name)
                results[table_name] = {"status": "SKIPPED"}
                continue
            result_df = cfg_t["fn"](df)
            out = f"{gold}/{table_name}/report_date={report_date}"
            result_df.write.mode("overwrite").option("compression","snappy").parquet(out)
            cnt = result_df.count()
            log.info("Written gold -> %s (%d rows)", table_name, cnt)
            results[table_name] = {"status": "SUCCESS", "path": out}
        except Exception as e:
            log.exception("Failed: %s: %s", table_name, e)
            results[table_name] = {"status": "FAILED", "error": str(e)}
            status = "PARTIAL"

    end_time = utcnow()
    insert_audit_record(
        run_id=run_id, dag_id=dag_id, task_id=task_id,
        collection_name="gold_layer", layer="gold",
        start_time=start_time, end_time=end_time,
        records_extracted=0, records_loaded=0, records_failed=0,
        watermark_start=None, watermark_end=None,
        status=status, error_message=None,
        hdfs_path=cfg["hdfs"]["gold_path"],
    )
    log.info("Gold results: %s", results)
    return results

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id",      default=generate_run_id())
    p.add_argument("--dag-id",      default="manual")
    p.add_argument("--task-id",     default="gold_aggregations")
    p.add_argument("--report-date", default=None)
    return p.parse_args()

def main():
    args  = parse_args()
    spark = get_spark_session(app_name="Gold_Aggregations")
    try:
        results = build_all_gold(spark, args.run_id, args.dag_id, args.task_id, args.report_date)
        log.info("Gold results: %s", results)
        if all(v.get("status") == "FAILED" for v in results.values()):
            sys.exit(1)
    finally:
        stop_spark(spark)

if __name__ == "__main__":
    main()
