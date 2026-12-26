import sys
import time
import math
import random
from urllib.parse import urlparse
 
import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
 
from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import col, lit, when, coalesce, expr, countDistinct
from pyspark.sql.types import StructType, StructField, StringType, BooleanType
 
 
# CLI parser for EMR array-style args:
# ["--key","value","--key2","value2"]
def parse_cli_args(args_list):
    args_dict = {}
    i = 0
    while i < len(args_list):
        if args_list[i].startswith("--"):
            key = args_list[i][2:]
            if i + 1 < len(args_list) and not args_list[i + 1].startswith("--"):
                args_dict[key] = args_list[i + 1]
                i += 2
            else:
                args_dict[key] = None
                i += 1
        else:
            i += 1
    return args_dict
 
 
def log_df_counts(df, label):
    """Print total and table-wise counts. Uses a single groupBy job — no separate count() call.
    Returns the total row count so callers can reuse it without a second Spark action."""
    by_table = (
        df.groupBy("source_object")
        .count()
        .orderBy(col("count").desc(), col("source_object"))
        .collect()
    )
    total = sum(r["count"] for r in by_table)
    print(f"[SUMMARY] {label} total_count={total}")
    if total == 0:
        return total
    print(f"[SUMMARY] {label} by table:")
    for row in by_table:
        print(f"  - {row['source_object']}: {row['count']}")
    return total
 
 
def log_archive_result_counts(result_df):
    """
    Scan result_df ONCE with a single groupBy on (source_object, archived) to produce
    both success and failed counts per table — replaces three separate log_df_counts
    calls that would each trigger a full scan.
    Returns (total_success, total_failed).
    """
    rows = (
        result_df
        .groupBy("source_object", "archived")
        .count()
        .collect()
    )
    success_rows = sorted([r for r in rows if r["archived"] is True],  key=lambda x: -x["count"])
    failed_rows  = sorted([r for r in rows if r["archived"] is not True], key=lambda x: -x["count"])
    total_success = sum(r["count"] for r in success_rows)
    total_failed  = sum(r["count"] for r in failed_rows)
    total         = total_success + total_failed
 
    print(f"[SUMMARY] Archive attempt output total_count={total}")
    print(f"[SUMMARY] Archive success total_count={total_success}")
    if total_success > 0:
        print("[SUMMARY] Archive success by table:")
        for r in success_rows:
            print(f"  - {r['source_object']}: {r['count']}")
    print(f"[SUMMARY] Archive failed total_count={total_failed}")
    if total_failed > 0:
        print("[SUMMARY] Archive failed by table:")
        for r in failed_rows:
            print(f"  - {r['source_object']}: {r['count']}")
    return total_success, total_failed
 
 
def log_processed_sync_counts(result_df):
    """
    Print processed-status archival verification summary using moved_to_archive flag.
    """
    if "moved_to_archive" not in result_df.columns:
        print("[WARN] Processed sync summary skipped: moved_to_archive column not present in result.")
        return
 
    rows = (
        result_df
        .filter(col("source_status") == "processed")
        .groupBy("source_object", "moved_to_archive", "archived")
        .count()
        .collect()
    )
 
    total_processed = sum(r["count"] for r in rows)
    moved_count = sum(r["count"] for r in rows if r["moved_to_archive"] is True)
    not_moved_count = sum(
        r["count"]
        for r in rows
        if r["moved_to_archive"] is not True and r["archived"] is True
    )
    failed_count = sum(r["count"] for r in rows if r["archived"] is not True)
 
    print(f"[SUMMARY] Processed sync total_count={total_processed}")
    print(f"[SUMMARY] Processed sync moved_to_archive_count={moved_count}")
    print(f"[SUMMARY] Processed sync not_moved_count={not_moved_count}")
    print(f"[SUMMARY] Processed sync failed_count={failed_count}")
 
    moved_by_table = sorted(
        [r for r in rows if r["moved_to_archive"] is True],
        key=lambda x: -x["count"],
    )
    if moved_by_table:
        print("[SUMMARY] Processed sync moved_to_archive by table:")
        for r in moved_by_table:
            print(f"  - {r['source_object']}: {r['count']}")
 
 
def log_status_breakdown(spark, catalog, db, table, source_id, workflow_id, table_list, days, verify_processed_archive_sync=False):
    """
    Diagnostic summary: count records by status with the exact same filters
    used by archival candidate queries.
    """
    source_filter = f"and h.source_id = {sql_quote(source_id)}" if source_id else ""
    workflow_filter = f"and h.workflow_id = {sql_quote(workflow_id)}" if workflow_id else ""
 
    table_filter = ""
    if table_list:
        tables_csv = ",".join([sql_quote(t) for t in table_list])
        table_filter = f"and h.source_object in ({tables_csv})"
 
    date_filter = ""
    if days > 0:
        date_filter = f"and to_date(h.rec_updated_date) < date_sub(current_date(), {days})"
 
    status_values = ["'to_be_archived'", "'skipped_emptyfile'"]
    if verify_processed_archive_sync:
        status_values.append("'processed'")
    status_filter = ", ".join(status_values)
 
    status_diag_sql = f"""
        select
            h.source_object,
            lower(h.status) as status,
            count(*) as cnt
        from {catalog}.{db}.{table} h
        where lower(h.status) in ({status_filter})
          {source_filter}
          {workflow_filter}
          {table_filter}
          {date_filter}
        group by h.source_object, lower(h.status)
        order by lower(h.status), h.source_object
    """
 
    # Single collect — total derived in Python; avoids a second Spark job
    diag_rows = spark.sql(status_diag_sql).collect()
    total = int(sum(r["cnt"] for r in diag_rows))
    archivable_count = int(sum(r["cnt"] for r in diag_rows if r["status"] in ("to_be_archived", "skipped_emptyfile")))
    processed_count = int(sum(r["cnt"] for r in diag_rows if r["status"] == "processed")) if verify_processed_archive_sync else 0
    print(f"[SUMMARY] Status diagnostic rows (filtered scope) total_count={total}")
    print(f"[SUMMARY] Status diagnostic archivable_count (to_be_archived + skipped_emptyfile)={archivable_count}")
    if verify_processed_archive_sync:
        print(f"[SUMMARY] Status diagnostic processed_count (verify sync)={processed_count}")
    if total == 0:
        print("[SUMMARY] Status diagnostic found zero matching rows eligible for archival")
        return archivable_count, processed_count
 
    # Print totals per status group, then per table
    from collections import defaultdict
    by_status = defaultdict(int)
    for r in diag_rows:
        by_status[r["status"]] += r["cnt"]
    print("[SUMMARY] Status diagnostic totals by status:")
    for status, cnt in sorted(by_status.items()):
        print(f"  - {status}: {cnt}")
    print("[SUMMARY] Status diagnostic by table/status:")
    for r in diag_rows:
        print(f"  - {r['source_object']} | {r['status']}: {r['cnt']}")
    return archivable_count, processed_count
 
 
def is_retryable_merge_error(err_msg):
    err_lower = err_msg.lower()
    return (
        "ValidationException" in err_msg
        or "Found conflicting files" in err_msg
        or "CommitFailedException" in err_msg
        or "Cannot commit" in err_msg
        or "base metadata location" in err_msg
        or "ConcurrentModificationException" in err_msg
        or "conflict" in err_lower
    )
 
 
def run_merge_with_retry(
    spark,
    merge_sql,
    table_name,
    max_retries=12,
    base_sleep_seconds=5,
    max_retry_minutes=180,
):
    """
    Retry Iceberg MERGE on optimistic-concurrency conflicts.
    """
    attempt = 0
    start_ts = time.time()
    retry_window_seconds = max(0, int(max_retry_minutes) * 60)
    while True:
        attempt += 1
        try:
            spark.sql(merge_sql)
            return
        except Exception as err:
            err_msg = str(err)
            retryable = is_retryable_merge_error(err_msg)
 
            within_retry_window = retry_window_seconds == 0 or (time.time() - start_ts) < retry_window_seconds
            retries_available = max_retries <= 0 or attempt < max_retries
 
            if retryable and retries_available and within_retry_window:
                # Refresh table metadata before retrying so each attempt rebases on latest snapshot.
                try:
                    spark.sql(f"REFRESH TABLE {table_name}")
                except Exception:
                    pass
 
                # Cap sleep to 60s max — sleeping longer than spark.network.timeout (600s configured)
                # is safe now, but 60s keeps retries responsive and well within heartbeat limits.
                sleep_for = min(base_sleep_seconds * (2 ** min(attempt - 1, 6)), 60) + random.uniform(0.0, 5.0)
                print(
                    f"[WARN] Merge conflict for table '{table_name}' on attempt {attempt}/{max_retries}. "
                    f"Retrying in {sleep_for:.2f}s"
                )
                time.sleep(sleep_for)
                continue
 
            print(
                f"[ERROR] Merge failed for table '{table_name}' after {attempt} attempt(s). "
                f"Retryable={retryable}. Error={err_msg}"
            )
            raise
 
 
def parse_s3_uri(s3_uri):
    parsed = urlparse(s3_uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Invalid S3 URI: {s3_uri}")
    return parsed.netloc, parsed.path.lstrip("/")
 
 
def build_archive_key(source_key, archive_prefix):
    return f"{archive_prefix.strip('/')}/{source_key.lstrip('/')}" if archive_prefix else source_key
 
 
def is_not_found_error(err):
    code = str(err.response.get("Error", {}).get("Code", "")).lower()
    return code in ("nosuchkey", "404", "notfound", "nosuchbucket")
 
 
def s3_object_exists(s3_client, bucket, key):
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as ce:
        if is_not_found_error(ce):
            return False
        raise
 
 
def sql_quote(value):
    return "'" + str(value).replace("'", "''") + "'"
 
 
def parse_bool(value, default=False):
    if value is None:
        return default
    return str(value).strip().lower() in ("true", "1", "yes", "y")
 
 
def validate_inputs(inputs):
    required = ["operational_table_database", "operational_catalog_warehouse", "archive_bucket"]
    missing = [k for k in required if not str(inputs.get(k, "")).strip()]
    if missing:
        raise ValueError(f"Missing required input(s): {', '.join(missing)}")
 
    checkpoint_mode = inputs.get("checkpoint_mode", "reuse_or_write").strip().lower()
    allowed_checkpoint_modes = {"write_only", "reuse_or_write", "off"}
    if checkpoint_mode not in allowed_checkpoint_modes:
        raise ValueError(
            "Invalid checkpoint_mode. Expected one of: write_only, reuse_or_write, off"
        )
 
    checkpoint_path = inputs.get("checkpoint_path", "").strip()
    if checkpoint_path and not checkpoint_path.lower().startswith("s3://"):
        raise ValueError("checkpoint_path must be an s3:// URI")
 
    int_rules = {
        "archive_parallelism": (1, None),
        "no_of_days_back": (0, None),
        "archive_max_retries": (1, None),
        "archive_retry_sleep_seconds": (0, None),
        "merge_max_retries": (0, None),
        "merge_retry_sleep_seconds": (1, None),
        "merge_retry_max_minutes": (0, None),
        "merge_fallback_buckets": (2, None),
    }
    for key, (min_value, max_value) in int_rules.items():
        if key not in inputs or inputs.get(key) is None or str(inputs.get(key)).strip() == "":
            continue
        try:
            value = int(str(inputs.get(key)).strip())
        except Exception:
            raise ValueError(f"Input '{key}' must be an integer")
        if value < min_value:
            raise ValueError(f"Input '{key}' must be >= {min_value}")
        if max_value is not None and value > max_value:
            raise ValueError(f"Input '{key}' must be <= {max_value}")
 
 
class UnifiedArchivalProcessor:
 
    def __init__(self, spark):
        self.spark = spark
 
    def load_candidates(self, catalog, db, table, source_id, workflow_id, table_list, days):
        source_filter = f"and h.source_id = {sql_quote(source_id)}" if source_id else ""
        workflow_filter = f"and h.workflow_id = {sql_quote(workflow_id)}" if workflow_id else ""
 
        table_filter = ""
        if table_list:
            tables_csv = ",".join([sql_quote(t) for t in table_list])
            table_filter = f"and h.source_object in ({tables_csv})"
 
        date_filter = ""
        if days > 0:
            date_filter = f"and to_date(h.rec_updated_date) < date_sub(current_date(), {days})"
 
        query = f"""
            select distinct
                h.source_object,
                h.s3_file_path,
                lower(h.status) as source_status,
                case
                    when lower(h.status) = 'to_be_archived' then 'Processed'
                    when lower(h.status) = 'skipped_emptyfile' then 'Processed_EmptyFile'
                end as target_status
            from {catalog}.{db}.{table} h
            where lower(h.status) in ('to_be_archived', 'skipped_emptyfile')
              {source_filter}
              {workflow_filter}
              {table_filter}
              {date_filter}
        """
        return self.spark.sql(query)
 
    def load_candidates_with_processed_check(
        self,
        catalog,
        db,
        table,
        source_id,
        workflow_id,
        table_list,
        days,
        verify_processed_archive_sync,
    ):
        source_filter = f"and h.source_id = {sql_quote(source_id)}" if source_id else ""
        workflow_filter = f"and h.workflow_id = {sql_quote(workflow_id)}" if workflow_id else ""
 
        table_filter = ""
        if table_list:
            tables_csv = ",".join([sql_quote(t) for t in table_list])
            table_filter = f"and h.source_object in ({tables_csv})"
 
        date_filter = ""
        if days > 0:
            date_filter = f"and to_date(h.rec_updated_date) < date_sub(current_date(), {days})"
 
        status_values = ["'to_be_archived'", "'skipped_emptyfile'"]
        if verify_processed_archive_sync:
            status_values.append("'processed'")
        status_filter = ", ".join(status_values)
 
        query = f"""
            select distinct
                h.source_object,
                h.s3_file_path,
                lower(h.status) as source_status,
                case
                    when lower(h.status) = 'to_be_archived' then 'Processed'
                    when lower(h.status) = 'skipped_emptyfile' then 'Processed_EmptyFile'
                    else null
                end as target_status
            from {catalog}.{db}.{table} h
            where lower(h.status) in ({status_filter})
              {source_filter}
              {workflow_filter}
              {table_filter}
              {date_filter}
        """
        return self.spark.sql(query)
 
    def archive_files_parallel(
        self,
        df,
        bucket,
        prefix,
        region,
        parallelism,
        row_count=None,
        max_retries=5,
        retry_sleep_seconds=2,
    ):
        result_schema = StructType([
            StructField("source_object", StringType(), True),
            StructField("s3_file_path",  StringType(), True),
            StructField("source_status", StringType(), True),
            StructField("target_status", StringType(), True),
            StructField("moved_to_archive", BooleanType(), True),
            StructField("archived",      BooleanType(), True),
            StructField("error_message", StringType(), True),
        ])
 
        # Cap parallelism so partitions are not microscopic.
        # Target ~200 rows/partition; never exceed the requested parallelism ceiling.
        if row_count and row_count > 0:
            effective_parallelism = max(1, min(parallelism, math.ceil(row_count / 200)))
        else:
            effective_parallelism = parallelism
        print(f"[INFO] archive_files_parallel: row_count={row_count}, effective_parallelism={effective_parallelism}")
 
        df = df.repartition(effective_parallelism, col("s3_file_path"))
 
        # NOTE: only module-level names and closures over primitive locals are safe
        # inside mapPartitions — no self / SparkSession references.
        def parse_s3_uri_local(s3_uri):
            return parse_s3_uri(s3_uri)
 
        def archive_key_local(source_key, archive_prefix):
            return build_archive_key(source_key, archive_prefix)
 
        def _is_not_found_error(err):
            return is_not_found_error(err)
 
        def _exists(s3_client, check_bucket, check_key):
            return s3_object_exists(s3_client, check_bucket, check_key)
 
        def process(rows):
            s3 = boto3.client(
                "s3",
                region_name=region,
                config=BotoConfig(max_pool_connections=200),
            )
            processed = 0
            for r in rows:
                processed += 1
                if processed % 200 == 0:
                    print(f"[PROGRESS] archive partition: {processed} files processed so far")
 
                try:
                    src_bucket, src_key = parse_s3_uri_local(r["s3_file_path"])
                    dst_key = archive_key_local(src_key, prefix)
                    source_status = (r["source_status"] or "").lower()
 
                    archived = False
                    moved_to_archive = False
                    last_error = None
 
                    if source_status == "processed":
                        src_exists = _exists(s3, src_bucket, src_key)
 
                        # For already-processed rows, landing is source-of-truth:
                        # if landing exists, always copy to archive (overwrite if present)
                        # and then delete from landing.
                        if src_exists:
                            for attempt in range(1, int(max_retries) + 1):
                                try:
                                    s3.copy_object(
                                        Bucket=bucket,
                                        Key=dst_key,
                                        CopySource={"Bucket": src_bucket, "Key": src_key},
                                    )
                                    s3.delete_object(Bucket=src_bucket, Key=src_key)
                                    archived = True
                                    moved_to_archive = True
                                    last_error = None
                                    break
                                except ClientError as ce:
                                    last_error = str(ce)
                                    if attempt < int(max_retries):
                                        time.sleep(float(retry_sleep_seconds) * attempt)
                                except Exception as e:
                                    last_error = str(e)
                                    if attempt < int(max_retries):
                                        time.sleep(float(retry_sleep_seconds) * attempt)
                        else:
                            # If landing is missing (archive may or may not have the file),
                            # leave as-is and do not count as a failure.
                            archived = True
                            last_error = None
                    else:
                        for attempt in range(1, int(max_retries) + 1):
                            try:
                                s3.copy_object(
                                    Bucket=bucket,
                                    Key=dst_key,
                                    CopySource={"Bucket": src_bucket, "Key": src_key},
                                )
                                s3.delete_object(Bucket=src_bucket, Key=src_key)
                                archived = True
                                moved_to_archive = True
                                break
                            except ClientError as ce:
                                code = ce.response.get("Error", {}).get("Code", "")
                                if code in ("NoSuchKey", "404"):
                                    try:
                                        s3.head_object(Bucket=bucket, Key=dst_key)
                                        archived = True
                                        moved_to_archive = False
                                        last_error = None
                                    except ClientError as archive_ce:
                                        if _is_not_found_error(archive_ce):
                                            archived = True
                                            moved_to_archive = False
                                            last_error = "Source file missing. Auto-closed"
                                        else:
                                            last_error = str(archive_ce)
                                    except Exception as archive_err:
                                        last_error = str(archive_err)
                                    break
                                last_error = str(ce)
                                if attempt < int(max_retries):
                                    time.sleep(float(retry_sleep_seconds) * attempt)
                            except Exception as e:
                                last_error = str(e)
                                if attempt < int(max_retries):
                                    time.sleep(float(retry_sleep_seconds) * attempt)
 
                    yield Row(
                        source_object=r["source_object"],
                        s3_file_path=r["s3_file_path"],
                        source_status=r["source_status"],
                        target_status=r["target_status"],
                        moved_to_archive=moved_to_archive,
                        archived=archived,
                        error_message=last_error,
                    )
                except Exception as e:
                    yield Row(
                        source_object=r["source_object"],
                        s3_file_path=r["s3_file_path"],
                        source_status=r["source_status"],
                        target_status=r["target_status"],
                        moved_to_archive=False,
                        archived=False,
                        error_message=str(e),
                    )
 
        rdd = df.rdd.mapPartitions(process)
        return self.spark.createDataFrame(rdd, result_schema)
 
    def detect_missing_files_parallel(self, df, region, parallelism, row_count=None):
        result_schema = StructType([
            StructField("source_object", StringType(), True),
            StructField("s3_file_path",  StringType(), True),
            StructField("source_status", StringType(), True),
            StructField("target_status", StringType(), True),
            StructField("new_message",   StringType(), True),
        ])
 
        if row_count and row_count > 0:
            effective_parallelism = max(1, min(parallelism, math.ceil(row_count / 50)))
        else:
            effective_parallelism = parallelism
        print(f"[INFO] detect_missing_files_parallel: row_count={row_count}, effective_parallelism={effective_parallelism}")
 
        df = df.repartition(effective_parallelism, col("s3_file_path"))
 
        def parse_s3_uri_local(s3_uri):
            return parse_s3_uri(s3_uri)
 
        def process(rows):
            s3 = boto3.client("s3", region_name=region)
            for r in rows:
                try:
                    src_bucket, src_key = parse_s3_uri_local(r["s3_file_path"])
                    s3.head_object(Bucket=src_bucket, Key=src_key)
                except ClientError as ce:
                    code = str(ce.response.get("Error", {}).get("Code", "")).lower()
                    if code in ("404", "nosuchkey", "notfound", "nosuchbucket"):
                        yield Row(
                            source_object=r["source_object"],
                            s3_file_path=r["s3_file_path"],
                            source_status=r["source_status"],
                            target_status=r["target_status"],
                            new_message="Source file missing. Auto-closed",
                        )
                except Exception:
                    continue
 
        rdd = df.rdd.mapPartitions(process)
        return self.spark.createDataFrame(rdd, result_schema)
 
def create_spark_session(
    warehouse,
    executor_cores,
    executor_memory,
    driver_cores,
    driver_memory,
    executor_memory_overhead,
    driver_memory_overhead,
    dynamic_allocation_enabled,
    dynamic_allocation_min_executors,
    dynamic_allocation_initial_executors,
    dynamic_allocation_max_executors,
    shuffle_partitions,
):
    return (
        SparkSession.builder
        .appName("UnifiedArchivalProcessor")
 
        # Spark compute settings
        .config("spark.executor.cores", executor_cores)
        .config("spark.executor.memory", executor_memory)
        .config("spark.executor.memoryOverhead", executor_memory_overhead)
        .config("spark.driver.cores", driver_cores)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.memoryOverhead", driver_memory_overhead)
 
        # Dynamic allocation for EMR Serverless
        .config("spark.dynamicAllocation.enabled", dynamic_allocation_enabled)
        .config("spark.dynamicAllocation.minExecutors", dynamic_allocation_min_executors)
        .config("spark.dynamicAllocation.initialExecutors", dynamic_allocation_initial_executors)
        .config("spark.dynamicAllocation.maxExecutors", dynamic_allocation_max_executors)
 
        # Shuffle / execution tuning
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", "true")
 
        # Network / heartbeat: prevent executor loss during long merge retry sleeps.
        # Default spark.network.timeout is 120s — backoff sleeps can exceed this.
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.rpc.askTimeout", "600s")
        .config("spark.rpc.lookupTimeout", "600s")
 
        # S3 tuning
        .config("spark.hadoop.fs.s3a.connection.maximum", "200")
        .config("spark.hadoop.fs.s3a.threads.max", "200")
 
        # Iceberg / Glue catalog
        .config("spark.sql.catalog.operational_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.operational_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.operational_catalog.warehouse", warehouse)
        .config("spark.sql.catalog.operational_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
 
        .enableHiveSupport()
        .getOrCreate()
    )
 
 
if __name__ == "__main__":
    inputs = parse_cli_args(sys.argv[1:])
    print(f"[INFO] Parsed inputs keys: {sorted(list(inputs.keys()))}")
    validate_inputs(inputs)
 
    catalog = "operational_catalog"
    db = inputs["operational_table_database"]
    warehouse = inputs["operational_catalog_warehouse"]
    archive_bucket = inputs["archive_bucket"]
    table = inputs.get("s3_ingestion_history_table", "bronze_s3_ingestion_source_file_history")
 
    source_id = inputs.get("source_id")
    workflow_id = inputs.get("workflow_id")
 
    table_list = [t.strip() for t in inputs.get("table_list", "").split(",") if t.strip()]
    if table_list:
        print(f"[INFO] Table filter enabled: {table_list}")
    else:
        print("[INFO] Table filter not provided; all eligible tables will be considered")
 
    region = inputs.get("aws_region", "us-east-2")
    parallelism = int(inputs.get("archive_parallelism", 800))
    days = int(inputs.get("no_of_days_back", 0))
    archive_max_retries = int(inputs.get("archive_max_retries", "5"))
    archive_retry_sleep_seconds = int(inputs.get("archive_retry_sleep_seconds", "2"))
    verify_processed_archive_sync = inputs.get("verify_processed_archive_sync", "false").lower() == "true"
 
    # Optional checkpoint path: persists archive result to S3 before MERGE.
    # On rerun after a MERGE failure, the script reloads from checkpoint instead
    # of re-running S3 copy+delete, preventing double-archival.
    # Example: s3://my-archive-bucket/checkpoints/archival-result/
    checkpoint_path = inputs.get("checkpoint_path", "").rstrip("/")
    # checkpoint_mode options:
    # - write_only: always run fresh archive, then overwrite checkpoint
    # - reuse_or_write (default): try loading existing checkpoint first, otherwise run and write
    #   This enables automatic recovery after MERGE failures without manual intervention.
    # - off: disable checkpoint read/write
    checkpoint_mode = inputs.get("checkpoint_mode", "reuse_or_write").strip().lower()
    # cleanup_checkpoint: whether to delete checkpoint after successful MERGE.
    # Set to false to preserve checkpoint for partial reruns.
    cleanup_checkpoint = inputs.get("cleanup_checkpoint", "true").lower() == "true"
    if not checkpoint_path and checkpoint_mode != "off":
        print("[WARN] checkpoint_mode is enabled but checkpoint_path is missing. Disabling checkpointing for this run.")
        checkpoint_mode = "off"
 
    executor_cores = int(inputs.get("spark_executor_cores", 4))
    executor_memory = inputs.get("spark_executor_memory", "8g")
    driver_cores = int(inputs.get("spark_driver_cores", 2))
    driver_memory = inputs.get("spark_driver_memory", "4g")
    executor_memory_overhead = inputs.get("spark_executor_memory_overhead", "4g")
    driver_memory_overhead = inputs.get("spark_driver_memory_overhead", "2g")
    dynamic_allocation_enabled = inputs.get("spark_dynamic_allocation_enabled", "true")
    dynamic_allocation_min_executors = inputs.get("spark_dynamic_allocation_min_executors", "10")
    dynamic_allocation_initial_executors = inputs.get("spark_dynamic_allocation_initial_executors", "30")
    dynamic_allocation_max_executors = inputs.get("spark_dynamic_allocation_max_executors", "100")
    shuffle_partitions = inputs.get("spark_sql_shuffle_partitions", str(max(parallelism, 800)))
    merge_max_retries = int(inputs.get("merge_max_retries", "12"))
    merge_retry_sleep_seconds = int(inputs.get("merge_retry_sleep_seconds", "5"))
    merge_retry_max_minutes = int(inputs.get("merge_retry_max_minutes", "180"))
    merge_fallback_enabled = parse_bool(inputs.get("merge_fallback_enabled", "true"), default=True)
    merge_fallback_buckets = int(inputs.get("merge_fallback_buckets", "32"))
 
    spark = create_spark_session(
        warehouse,
        executor_cores,
        executor_memory,
        driver_cores,
        driver_memory,
        executor_memory_overhead,
        driver_memory_overhead,
        dynamic_allocation_enabled,
        dynamic_allocation_min_executors,
        dynamic_allocation_initial_executors,
        dynamic_allocation_max_executors,
        shuffle_partitions,
    )
    print(
        "[INFO] Spark session created with "
        f"executor_cores={executor_cores}, executor_memory={executor_memory}, "
        f"executor_memory_overhead={executor_memory_overhead}, "
        f"driver_cores={driver_cores}, driver_memory={driver_memory}, "
        f"driver_memory_overhead={driver_memory_overhead}, "
        f"dynamic_allocation_enabled={dynamic_allocation_enabled}, "
        f"dynamic_allocation_min_executors={dynamic_allocation_min_executors}, "
        f"dynamic_allocation_initial_executors={dynamic_allocation_initial_executors}, "
        f"dynamic_allocation_max_executors={dynamic_allocation_max_executors}, "
        f"shuffle_partitions={shuffle_partitions}, "
        f"archive_max_retries={archive_max_retries}, archive_retry_sleep_seconds={archive_retry_sleep_seconds}, "
        f"merge_max_retries={merge_max_retries}, merge_retry_sleep_seconds={merge_retry_sleep_seconds}, "
        f"merge_retry_max_minutes={merge_retry_max_minutes}, "
        f"merge_fallback_enabled={merge_fallback_enabled}, merge_fallback_buckets={merge_fallback_buckets}, "
        f"checkpoint_mode={checkpoint_mode}, "
        f"verify_processed_archive_sync={verify_processed_archive_sync}, "
        f"parallelism={parallelism}, no_of_days_back={days}, region={region}"
    )
 
    app = UnifiedArchivalProcessor(spark)
 
    # Diagnostic breakdown to verify filtered status distribution in scope.
    archivable_count, processed_count = log_status_breakdown(
        spark,
        catalog,
        db,
        table,
        source_id,
        workflow_id,
        table_list,
        days,
        verify_processed_archive_sync,
    ) or (0, 0)
 
    effective_count = archivable_count + processed_count
    if effective_count == 0:
        print("[INFO] No eligible rows found in scope (to_be_archived, skipped_emptyfile, or processed). Skipping archival and MERGE.")
        if checkpoint_path and checkpoint_mode == "reuse_or_write":
            print("[WARN] A checkpoint may exist from a previous run. Since there is nothing to archive or merge, it will be ignored. Consider deleting it manually or setting cleanup_checkpoint=true.")
        spark.stop()
        import sys; sys.exit(0)
 
    candidates = app.load_candidates_with_processed_check(
        catalog,
        db,
        table,
        source_id,
        workflow_id,
        table_list,
        days,
        verify_processed_archive_sync,
    )
    # Cache so the DataFrame is not re-scanned from Iceberg on each action
    # (log_df_counts, archive_files_parallel, etc.)
    candidates.cache()
    candidate_count = log_df_counts(
        candidates.select("source_object", "s3_file_path"),
        "Eligible for archive/status processing",
    )
 
    archive_result_schema = StructType([
        StructField("source_object", StringType(), True),
        StructField("s3_file_path",  StringType(), True),
        StructField("source_status", StringType(), True),
        StructField("target_status", StringType(), True),
        StructField("moved_to_archive", BooleanType(), True),
        StructField("archived",      BooleanType(), True),
        StructField("error_message", StringType(), True),
    ])
 
    # ----------------------------------------------------------------
    # STAGE 1: S3 archival (copy + delete via mapPartitions)
    # checkpoint_mode=write_only (default): run archival, write parquet checkpoint,
    # then reload from parquet to sever the lazy mapPartitions lineage so that no
    # downstream action accidentally re-executes S3 copy+delete.
    # checkpoint_mode=reuse_or_write: load an existing checkpoint when available
    # (safe restart after a MERGE failure — files already archived).
    # checkpoint_mode=off: no parquet checkpoint; result persisted in memory+disk.
    # ----------------------------------------------------------------
    if candidate_count == 0:
        print("[INFO] No eligible ingestion-history records found; skipping candidate archival stage.")
        candidates.unpersist()
        result = spark.createDataFrame([], archive_result_schema)
    elif checkpoint_path and checkpoint_mode != "off":
        checkpoint_full = f"{checkpoint_path}/archival_result"
        if checkpoint_mode == "reuse_or_write":
            try:
                print(f"[INFO] Attempting checkpoint reload from: {checkpoint_full}")
                result = spark.read.parquet(checkpoint_full)
                print("[INFO] Loaded archive result from checkpoint — skipping S3 archival.")
                # Apply table_list filtering to checkpoint if specified, so only requested tables are merged
                if table_list:
                    result = result.filter(col("source_object").isin(table_list))
                    print(f"[INFO] Filtered checkpoint to tables: {table_list}")
                candidates.unpersist()
            except Exception:
                print("[INFO] No existing checkpoint found — running S3 archival.")
                result = app.archive_files_parallel(
                    candidates,
                    archive_bucket,
                    inputs.get("archive_prefix", ""),
                    region,
                    parallelism,
                    row_count=candidate_count,
                    max_retries=archive_max_retries,
                    retry_sleep_seconds=archive_retry_sleep_seconds,
                )
                result.write.mode("overwrite").parquet(checkpoint_full)
                print(f"[INFO] Archive result checkpointed to: {checkpoint_full}")
                result = spark.read.parquet(checkpoint_full)  # sever lazy lineage
                candidates.unpersist()
        else:
            # write_only: always archive fresh, overwrite checkpoint
            result = app.archive_files_parallel(
                candidates,
                archive_bucket,
                inputs.get("archive_prefix", ""),
                region,
                parallelism,
                row_count=candidate_count,
                max_retries=archive_max_retries,
                retry_sleep_seconds=archive_retry_sleep_seconds,
            )
            result.write.mode("overwrite").parquet(checkpoint_full)
            print(f"[INFO] Archive result checkpointed to: {checkpoint_full}")
            # CRITICAL: reload to sever lazy mapPartitions lineage.
            # Without this reload every downstream action (count/filter/show)
            # re-executes the full S3 copy+delete pipeline.
            result = spark.read.parquet(checkpoint_full)
            candidates.unpersist()
    else:
        result = app.archive_files_parallel(
            candidates,
            archive_bucket,
            inputs.get("archive_prefix", ""),
            region,
            parallelism,
            row_count=candidate_count,
            max_retries=archive_max_retries,
            retry_sleep_seconds=archive_retry_sleep_seconds,
        )
        candidates.unpersist()
        # No parquet: persist so downstream actions don't re-execute mapPartitions
        result.persist()
        print("[INFO] Checkpoint disabled (no path provided or checkpoint_mode=off).")
 
    # Cache result: success_df and failed_df are both derived from it;
    # caching prevents two separate parquet/memory scans.
    result.cache()
 
    # Single groupBy scan — replaces 3 separate log_df_counts calls (3 scans → 1)
    total_success, total_failed = log_archive_result_counts(result)
    if verify_processed_archive_sync:
        log_processed_sync_counts(result)
 
    failed_df  = result.filter(col("archived") != True)
 
    if total_failed > 0:
        print("[SUMMARY] Archive failed sample (up to 20 rows):")
        failed_df.select("source_object", "s3_file_path", "error_message").show(20, truncate=False)
        print("[SUMMARY] Top archive failure reasons:")
        (
            failed_df.groupBy("error_message")
            .count()
            .orderBy(col("count").desc())
            .show(20, truncate=False)
        )
 
    # ----------------------------------------------------------------
    # STAGE 2: Missing-file auto-close (head_object on failures only)
    # Scope is intentionally the failed subset — not the full candidate set.
    # ----------------------------------------------------------------
    empty_missing_schema = StructType([
        StructField("source_object", StringType(), True),
        StructField("s3_file_path",  StringType(), True),
        StructField("source_status", StringType(), True),
        StructField("target_status", StringType(), True),
        StructField("new_message",   StringType(), True),
    ])
    missing_updates = spark.createDataFrame([], empty_missing_schema)
 
    if total_failed > 0:
        failed_for_missing = (
            failed_df
            .select("source_object", "s3_file_path", "source_status", "target_status")
            .distinct()
        )
        log_df_counts(
            failed_for_missing.select("source_object", "s3_file_path"),
            "Archive failures sent for missing-file verification",
        )
        missing_updates = app.detect_missing_files_parallel(
            failed_for_missing, region, parallelism, row_count=total_failed
        )
        # Cache: missing_updates feeds both log_df_counts and the union below
        missing_updates.cache()
        log_df_counts(
            missing_updates.select("source_object", "s3_file_path"),
            "Missing files auto-closed from archive failures",
        )
 
    # ----------------------------------------------------------------
    # STAGE 3: Build full update set and run Iceberg MERGE
    # ----------------------------------------------------------------
    archival_updates = result.filter(
        (col("archived") == True) & col("target_status").isNotNull()
    ).select(
        col("source_object"),
        col("s3_file_path"),
        col("target_status"),
        when(
            col("moved_to_archive") == True,
            lit("Archived by unified adhoc archival job"),
        ).otherwise(
            coalesce(col("error_message"), lit("Archived by unified adhoc archival job"))
        ).alias("new_message"),
    )
 
    all_updates = (
        archival_updates
        .unionByName(
            missing_updates.filter(col("target_status").isNotNull()).select(
                "source_object",
                "s3_file_path",
                "target_status",
                "new_message",
            )
        )
        .dropDuplicates(["source_object", "s3_file_path"])
    )
 
    # Cache all_updates: queried for count/distinct and as merge source.
    all_updates.cache()
    all_updates_count = all_updates.count()
    print(f"[INFO] Total status updates to merge: {all_updates_count}")
 
    if all_updates_count > 0:
        current_user    = inputs.get("current_user", "System")
        table_count = all_updates.select(countDistinct("source_object").alias("cnt")).collect()[0]["cnt"]
       
        # Determine if checkpoint should be cleaned up after successful MERGE.
        # Safe to cleanup ONLY if:
        # - cleanup_checkpoint=true (user allows cleanup)
        # - NOT a partial reuse (i.e., not reusing checkpoint with table_list filter)
        # Partial reuse = checkpoint_mode == "reuse_or_write" AND table_list was provided
        is_partial_rerun = checkpoint_mode == "reuse_or_write" and table_list
        should_cleanup_checkpoint = cleanup_checkpoint and checkpoint_path and not is_partial_rerun
 
        all_updates.createOrReplaceTempView("v_archival_updates")
        merge_sql = f"""
            merge into {catalog}.{db}.{table} as tgt
            using v_archival_updates as src
            on  tgt.source_object = src.source_object
            and tgt.s3_file_path  = src.s3_file_path
            when matched and (
                (lower(tgt.status) = 'to_be_archived' and src.target_status = 'Processed')
                or
                (lower(tgt.status) = 'skipped_emptyfile' and src.target_status = 'Processed_EmptyFile')
            ) then update set
                tgt.status           = src.target_status,
                tgt.message          = src.new_message,
                tgt.rec_updated_user = {sql_quote(current_user)},
                tgt.rec_updated_date = current_timestamp()
        """
        print(f"[INFO] Running consolidated MERGE for {table_count} source_object table(s).")
        try:
            run_merge_with_retry(
                spark,
                merge_sql,
                f"{catalog}.{db}.{table}",
                max_retries=merge_max_retries,
                base_sleep_seconds=merge_retry_sleep_seconds,
                max_retry_minutes=merge_retry_max_minutes,
            )
            print("[INFO] Consolidated MERGE complete.")
        except Exception as merge_err:
            if not merge_fallback_enabled or not is_retryable_merge_error(str(merge_err)):
                raise
 
            print(
                f"[WARN] Consolidated MERGE failed with retryable conflict. "
                f"Attempting bucketed fallback with {merge_fallback_buckets} bucket(s)."
            )
            bucketed_updates = all_updates.withColumn(
                "_merge_bucket",
                expr(f"pmod(hash(source_object, s3_file_path), {merge_fallback_buckets})")
            )
            failed_buckets = []
            for b in range(merge_fallback_buckets):
                bucket_df = bucketed_updates.filter(col("_merge_bucket") == lit(b)).drop("_merge_bucket")
                bucket_df.createOrReplaceTempView("v_archival_updates_bucket")
                merge_sql_bucket = f"""
                    merge into {catalog}.{db}.{table} as tgt
                    using v_archival_updates_bucket as src
                    on  tgt.source_object = src.source_object
                    and tgt.s3_file_path  = src.s3_file_path
                    when matched and (
                        (lower(tgt.status) = 'to_be_archived' and src.target_status = 'Processed')
                        or
                        (lower(tgt.status) = 'skipped_emptyfile' and src.target_status = 'Processed_EmptyFile')
                    ) then update set
                        tgt.status           = src.target_status,
                        tgt.message          = src.new_message,
                        tgt.rec_updated_user = {sql_quote(current_user)},
                        tgt.rec_updated_date = current_timestamp()
                """
                try:
                    run_merge_with_retry(
                        spark,
                        merge_sql_bucket,
                        f"{catalog}.{db}.{table}",
                        max_retries=merge_max_retries,
                        base_sleep_seconds=merge_retry_sleep_seconds,
                        max_retry_minutes=merge_retry_max_minutes,
                    )
                    print(f"[INFO] Bucket MERGE complete: bucket={b}")
                except Exception as bucket_err:
                    failed_buckets.append((b, str(bucket_err)))
                    print(f"[ERROR] Bucket MERGE failed: bucket={b}, error={bucket_err}")
 
            if failed_buckets:
                failed_bucket_ids = ",".join([str(x[0]) for x in failed_buckets])
                raise Exception(
                    f"Bucketed merge fallback failed for bucket(s): {failed_bucket_ids}. "
                    "Check logs for detailed bucket errors."
                )
            print("[INFO] Bucketed MERGE fallback completed successfully.")
 
        # ----------------------------------------------------------------
        # Checkpoint cleanup: conditionally delete after successful MERGE.
        # Safe to cleanup only if this was NOT a partial rerun using reuse_or_write + table_list.
        # For partial reruns, preserve checkpoint for other failed tables.
        # ----------------------------------------------------------------
        if should_cleanup_checkpoint:
            try:
                from urllib.parse import urlparse as _urlparse
                parsed    = _urlparse(f"{checkpoint_path}/archival_result")
                cp_bucket = parsed.netloc
                cp_prefix = parsed.path.lstrip("/")
                s3c       = boto3.client("s3", region_name=region)
                paginator = s3c.get_paginator("list_objects_v2")
                objects   = [
                    {"Key": obj["Key"]}
                    for page in paginator.paginate(Bucket=cp_bucket, Prefix=cp_prefix)
                    for obj in page.get("Contents", [])
                ]
                if objects:
                    for i in range(0, len(objects), 1000):
                        s3c.delete_objects(Bucket=cp_bucket, Delete={"Objects": objects[i:i + 1000]})
                print(f"[INFO] Checkpoint cleaned up: {checkpoint_path}/archival_result")
            except Exception as cp_err:
                print(f"[WARN] Checkpoint cleanup failed (non-fatal): {cp_err}")
        elif is_partial_rerun:
            print(
                f"[INFO] Checkpoint retained because this run reused checkpoint "
                f"with partial table_list={table_list}. Other tables may need this checkpoint for retry."
            )
        elif not cleanup_checkpoint:
            print(
                f"[INFO] Checkpoint retained: cleanup_checkpoint=false. "
                f"Remove manually or pass cleanup_checkpoint=true on next run."
            )
    else:
        print("[INFO] No updates to merge into ingestion history.")
 
    # Release cached DataFrames
    all_updates.unpersist()
    missing_updates.unpersist()
    result.unpersist()
 
    fail_on_archive_errors = inputs.get("fail_on_archive_errors", "true").lower() == "true"
    if fail_on_archive_errors and total_failed > 0:
        raise Exception(
            f"Archival completed with {total_failed} failed file(s). "
            "Set --fail_on_archive_errors false to suppress, or check failure summary logs."
        )
 
    print("[INFO] Unified archival job completed successfully.")
    spark.stop()
 