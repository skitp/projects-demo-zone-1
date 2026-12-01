# %run or import your observability module
from spark_engine.common.observability import GDAPObservability
from spark_engine.common.error_and_retry_handlers import delta_operations_handler

elt_id = "60ee9ba3-8f82-418f-ac72-b0cea3c978f4"
update_elt_log = True

gdapo = GDAPObservability(spark)
logger = gdapo.logger   # GDAPLogging-backed logger

def get_current_user():
    return delta_operations_handler(
        lambda: spark.sql("SELECT current_user() AS current_user").collect()[0].current_user
    )

logger.info(f"Starting metadata log ingestion for elt_id={elt_id}")

lakehouse_manager = gdapo.lakehouse_manager
json_log_path = f"{lakehouse_manager.lakehouse_path}/Files/Metadata_Logs"
current_user = get_current_user()

# Single call does parsing, batch write, and file cleanup
log_dict = gdapo.process_metadata_log_files(
    json_log_path=json_log_path,
    current_user=current_user,
    delete_after_success=True,
)

# Zone-level logs (once)
gdapo.process_zone_logs(log_dict)

if update_elt_log:
    logger.info("Updating elt_log table...")
    gdapo.update_elt_log(master_run_id=elt_id)
    logger.info("elt_log table updated")

logger.info("Metadata log processing completed")
