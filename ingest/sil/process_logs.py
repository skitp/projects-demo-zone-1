from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    LongType, DoubleType, IntegerType
)
from spark_engine.common.lakehouse import LakehouseManager
from spark_engine.common.error_and_retry_handlers import delta_operations_handler
from spark_engine.common.observability import GDAPObservability
import json
from datetime import datetime

elt_id = "60ee9ba3-8f82-418f-ac72-b0cea3c978f4"
update_elt_log = True

def get_current_user():
    return delta_operations_handler(
        lambda: spark.sql("SELECT current_user() AS current_user").collect()[0].current_user
    )

def safe_json_loads(obj):
    if isinstance(obj, str):
        return json.loads(obj)
    return obj or {}

def get_raw_zone_start_time(file_content):
    meta = file_content.get("metadata", {})
    if isinstance(meta, str):
        return None
    exec_details = meta.get("executionDetails") or []
    return exec_details[0].get("start") if exec_details else None

def get_curated_zone_start_time(file_content):
    meta = file_content.get("metadata", {})
    run_output = safe_json_loads(meta.get("runOutput"))
    return run_output.get("ingestion", {}).get("startTime")

def get_extract_zone_start_time(file_content):
    return file_content.get("metadata", {}).get("extractStartTime")

def extract_raw_metrics(file_content):
    meta = file_content.get("metadata", {})
    if isinstance(meta, str):
        meta = {}
    status = "Succeeded"
    if (meta.get("errors") and len(meta["errors"]) > 0) or \
       (meta.get("executionDetails") or [{}])[0].get("status") == "Canceled":
        status = "Failed"

    files_read = meta.get("filesRead") or meta.get("rowsRead")
    files_written = meta.get("filesWritten") or meta.get("rowsCopied")
    return {
        "data_read": meta.get("dataRead"),
        "data_written": meta.get("dataWritten"),
        "files_read": files_read,
        "files_written": files_written,
        "status": status,
        "throughput": meta.get("throughput"),
        "copy_duration": meta.get("copyDuration"),
    }

def extract_curated_metrics(file_content):
    meta = file_content.get("metadata", {})
    run_output = safe_json_loads(meta.get("runOutput"))
    ingestion = run_output.get("ingestion", {})
    status = "Failed" if "error_message" in ingestion else "Succeeded"
    return {
        "data_read": ingestion.get("sourceDataCount", -1),
        "data_written": ingestion.get("recordUpdates", -1),
        "source_file_path": file_content.get("source_file_path"),
        "status": status,
    }

def extract_extract_metrics(file_content):
    meta = file_content.get("metadata", {})
    if meta.get("error"):
        return {
            "data_read": None,
            "data_written": None,
            "status": "Failed",
            "copy_duration": None,
        }
    data_read = meta.get("outputBytes")
    return {
        "data_read": data_read,
        "data_written": data_read,
        "status": "Succeeded",
        "copy_duration": (meta.get("extractDuration") or 0) + (meta.get("copyDuration") or 0),
    }

def get_table_location_url(lakehouse_name="den_lhw_pdi_001_observability",
                           table_schema="audit",
                           table_name="") -> str:
    lm = LakehouseManager(lakehouse_name=lakehouse_name)
    return f"{lm.lakehouse_path}/Tables/{table_schema}/{table_name}"

# ---------------------------------------------------------------------------
# Main processing
# ---------------------------------------------------------------------------
lakehouse_manager = LakehouseManager(lakehouse_name="den_lhw_pdi_001_observability")
json_log_path = f"{lakehouse_manager.lakehouse_path}/Files/Metadata_Logs"
table_path = get_table_location_url(table_name="source_ingestion_log")

gdapo = GDAPObservability(spark)
current_user = get_current_user()

files = notebookutils.fs.ls(json_log_path)
print(f"Found {len(files)} log files to process")

rows = []
log_dict = {}          # still needed for zone-level aggregation
processed_files = []   # for cleanup after successful write
errors = []

for file_info in files:
    file_location = f"{json_log_path}/{file_info.name}"
    try:
        # Read whole file (small JSONs)
        content = spark.read.text(file_location, wholetext=True).first()["value"]
        if content.startswith("\ufeff"):
            content = content[1:]
        file_content = json.loads(content)

        # Normalize broken metadata
        if file_content.get("metadata") == "Error: Unable to parse JSON metadata":
            file_content["metadata"] = {
                "errors": [file_content["metadata"]],
                "executionDetails": [{
                    "status": "Failed",
                    "start": file_content.get("elt_start_date_time"),
                    "comment": "start time has been reset to elt_start_date_time!"
                }]
            }

        zone = file_content.get("zone")
        if zone == "Raw":
            start_dt = get_raw_zone_start_time(file_content)
            metrics = extract_raw_metrics(file_content)
        elif zone in ("Curated", "Product", "Integration"):
            start_dt = get_curated_zone_start_time(file_content)
            metrics = extract_curated_metrics(file_content)
        elif zone == "Extract":
            start_dt = get_extract_zone_start_time(file_content)
            metrics = extract_extract_metrics(file_content)
        else:
            raise ValueError(f"Unknown zone: {zone}")

        metadata_str = json.dumps(file_content.get("metadata"))

        row = {
            "run_id": str(file_content.get("run_id")),
            "elt_id": str(file_content.get("elt_id")),
            "product_name": str(file_content.get("product_name")),
            "feed_name": str(file_content.get("feed_name")),
            "source_system": str(file_content.get("source_system")),
            "dataset_name": str(file_content.get("dataset_name")),
            "metadata": metadata_str,
            "start_date_time": start_dt,
            "end_date_time": file_content.get("zone_end_date_time"),
            "inserted_by": current_user,
            "modified_by": current_user,
            "zone": zone,
            "data_read": metrics.get("data_read"),
            "data_written": metrics.get("data_written"),
            "files_read": metrics.get("files_read"),
            "files_written": metrics.get("files_written"),
            "status": metrics.get("status"),
            "throughput": metrics.get("throughput"),
            "copy_duration": metrics.get("copy_duration"),
            "source_file_path": metrics.get("source_file_path"),
        }
        rows.append(row)

        # Accumulate for zone-level logging (done once at the end)
        eid = file_content["elt_id"]
        if eid not in log_dict:
            log_dict[eid] = {}
        if zone not in log_dict[eid]:
            log_dict[eid][zone] = []
        log_dict[eid][zone].append(file_content)
        log_dict[eid][zone].sort(key=lambda x: x.get("zone_end_date_time") or "", reverse=True)

        processed_files.append(file_location)

    except Exception as e:
        errors.append((file_location, str(e)))
        print(f"Failed to parse {file_location}: {e}")

if errors:
    print(f"{len(errors)} file(s) failed to parse. Aborting write.")
    raise RuntimeError(f"Parsing errors: {errors}")

if not rows:
    print("No rows to write.")
else:
    # Explicit schema avoids inference surprises with nulls
    schema = StructType([
        StructField("run_id", StringType(), True),
        StructField("elt_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("feed_name", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("dataset_name", StringType(), True),
        StructField("metadata", StringType(), True),
        StructField("start_date_time", StringType(), True),   # cast later
        StructField("end_date_time", StringType(), True),
        StructField("inserted_by", StringType(), True),
        StructField("modified_by", StringType(), True),
        StructField("zone", StringType(), True),
        StructField("data_read", LongType(), True),
        StructField("data_written", LongType(), True),
        StructField("files_read", LongType(), True),
        StructField("files_written", LongType(), True),
        StructField("status", StringType(), True),
        StructField("throughput", DoubleType(), True),
        StructField("copy_duration", IntegerType(), True),
        StructField("source_file_path", StringType(), True),
    ])

    df = spark.createDataFrame(rows, schema=schema)
    df = (df
          .withColumn("start_date_time", col("start_date_time").cast("timestamp"))
          .withColumn("end_date_time", col("end_date_time").cast("timestamp"))
          .withColumn("data_read", col("data_read").cast("bigint"))
          .withColumn("data_written", col("data_written").cast("bigint"))
          .withColumn("throughput", col("throughput").cast("double"))
          .withColumn("copy_duration", col("copy_duration").cast("integer"))
    )

    # Single append
    (df.write
       .format("delta")
       .mode("append")
       .partitionBy("product_name", "feed_name", "source_system", "dataset_name")
       .save(table_path))

    print(f"Successfully appended {len(rows)} rows in one transaction.")

    # Delete processed files only after successful write
    for path in processed_files:
        try:
            notebookutils.fs.rm(path)
        except Exception as e:
            print(f"Warning: could not delete {path}: {e}")

# ---------------------------------------------------------------------------
# Zone-level logs (once, after the main write)
# ---------------------------------------------------------------------------
# NOTE: The original insert_zone_level_log / insert_elt_zone_log logic is left
# mostly intact below so you can drop it in.  The important change is that it
# is now called **once** instead of once per file.
#
# Paste your existing get_raw_zone_final_status, get_curated_zone_final_status,
# get_raw_data_size, get_curated_data_size, insert_zone_level_log,
# insert_elt_zone_log functions here (or import them).
#
# Then simply:
#
# if log_dict:
#     insert_elt_zone_log(log_dict, gdapo)

if update_elt_log:
    print("Updating elt_log table...")
    gdapo.update_elt_log(master_run_id=elt_id)
    print("elt_log table updated.")
