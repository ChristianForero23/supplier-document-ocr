# ═══════════════════════════════════════════════════════
# LOGGING, IDEMPOTENCY AND RESILIENCE HELPERS
# ═══════════════════════════════════════════════════════

from datetime import datetime, timezone, timedelta
import time
import uuid
import json
import traceback
from typing import Any, Callable, Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, LongType, DoubleType
)

# Technical errors that are usually worth retrying
RETRYABLE_ERROR_HINTS = (
    "timeout", "temporarily", "temporary", "connection", "connect", "429",
    "too many requests", "503", "502", "504", "throttl", "rate limit",
    "server error", "unavailable", "reset", "dns", "socket"
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def classify_error(exc: Exception | str, default: str = "fatal_error") -> str:
    """Classifies errors to distinguish business, transient and fatal failures."""
    msg = str(exc).lower()
    if any(h in msg for h in RETRYABLE_ERROR_HINTS):
        return "transient_error"
    if any(h in msg for h in ("validation", "not found", "missing", "mismatch", "invalid")):
        return "business_error"
    return default


def run_with_retries(
    fn: Callable[[], Any],
    *,
    max_attempts: int = 3,
    base_sleep_seconds: float = 2.0,
    retryable: Optional[Callable[[Exception], bool]] = None,
    operation_name: str = "operation",
) -> Any:
    """Runs an operation with exponential retry for transient failures."""
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            is_retryable = retryable(exc) if retryable else classify_error(exc) == "transient_error"
            if attempt >= max_attempts or not is_retryable:
                raise
            sleep_s = base_sleep_seconds * (2 ** (attempt - 1))
            print(f"[RETRY] {operation_name} failed attempt {attempt}/{max_attempts}: {exc}. Retrying in {sleep_s:.1f}s")
            time.sleep(sleep_s)
    raise last_exc


def safe_json_loads(raw: str, *, context: str = "model_response") -> dict:
    """Parses model JSON, stripping markdown fences and raising actionable errors."""
    if raw is None:
        raise ValueError(f"{context}: empty response")
    text = raw.strip()
    if text.startswith("```"):
        parts = text.split("```")
        text = parts[1] if len(parts) > 1 else text
        if text.strip().lower().startswith("json"):
            text = text.strip()[4:]
        text = text.strip()
    try:
        parsed = json.loads(text)
    except Exception as exc:
        preview = text[:500].replace("\n", " ")
        raise ValueError(f"{context}: invalid_json: {exc}; preview={preview}")
    if not isinstance(parsed, dict):
        raise ValueError(f"{context}: JSON root must be object, got {type(parsed).__name__}")
    return parsed


def merge_dataframe(df, target_table: str, merge_condition: str):
    """
    Idempotent upsert into Delta using MERGE INTO.

    Uses only the columns common to source and target to avoid failures when
    the table has columns added by migrations or fields not sent by a
    specific pipeline step.
    """
    spark = SparkSession.builder.getOrCreate()
    tmp_view = f"_merge_src_{uuid.uuid4().hex}"
    source_cols = df.columns
    target_cols = spark.table(target_table).columns
    common_cols = [c for c in target_cols if c in source_cols]
    if not common_cols:
        raise ValueError(f"No common columns found for MERGE into {target_table}")

    assignments = ",\n            ".join([f"t.`{c}` = s.`{c}`" for c in common_cols])
    insert_cols = ", ".join([f"`{c}`" for c in common_cols])
    insert_vals = ", ".join([f"s.`{c}`" for c in common_cols])

    df.createOrReplaceTempView(tmp_view)
    try:
        spark.sql(f"""
            MERGE INTO {target_table} AS t
            USING {tmp_view} AS s
            ON {merge_condition}
            WHEN MATCHED THEN UPDATE SET
                {assignments}
            WHEN NOT MATCHED THEN INSERT ({insert_cols})
            VALUES ({insert_vals})
        """)
    finally:
        spark.catalog.dropTempView(tmp_view)


def log_control(
    control_table: str,
    stage: str,
    sub_stage: str,
    status: str,
    message_id: str = None,
    case_id: str = None,
    thread_id: str = None,
    attempt_number: int = 1,
    error_message: str = None,
    error_type: str = None,
    output_summary: dict = None,
    started_at: datetime = None,
    ended_at: datetime = None,
):
    """Writes a row to control.process_log. The log is append-only by design."""
    spark = SparkSession.builder.getOrCreate()
    now = utc_now()
    started_at = started_at or now
    ended_at   = ended_at   or now
    duration   = (ended_at - started_at).total_seconds()

    row = [{
        "log_id":           str(uuid.uuid4()),
        "message_id":       message_id,
        "case_id":          case_id,
        "thread_id":        thread_id,
        "stage":            stage,
        "sub_stage":        sub_stage,
        "status":           status,
        "attempt_number":   attempt_number,
        "is_final_attempt": attempt_number >= 3,
        "started_at":       started_at,
        "ended_at":         ended_at,
        "duration_seconds": str(duration),
        "model_name":       None,
        "model_version":    None,
        "prompt_version":   None,
        "tokens_input":     None,
        "tokens_output":    None,
        "error_message":    error_message,
        "error_type":       error_type,
        "output_summary":   json.dumps(output_summary, ensure_ascii=False) if output_summary else None,
        "job_run_id":       spark.conf.get("spark.databricks.clusterUsageTags.runId", "local"),
        "notebook_path":    spark.conf.get("spark.databricks.notebook.path", "unknown"),
        "user_or_service":  "logic_app_trigger",
        "inserted_at":      now,
    }]

    schema = StructType([
        StructField("log_id",           StringType(),    False),
        StructField("message_id",       StringType(),    True),
        StructField("case_id",          StringType(),    True),
        StructField("thread_id",        StringType(),    True),
        StructField("stage",            StringType(),    False),
        StructField("sub_stage",        StringType(),    False),
        StructField("status",           StringType(),    False),
        StructField("attempt_number",   IntegerType(),   True),
        StructField("is_final_attempt", BooleanType(),   True),
        StructField("started_at",       TimestampType(), True),
        StructField("ended_at",         TimestampType(), True),
        StructField("duration_seconds", StringType(),    True),
        StructField("model_name",       StringType(),    True),
        StructField("model_version",    StringType(),    True),
        StructField("prompt_version",   StringType(),    True),
        StructField("tokens_input",     IntegerType(),   True),
        StructField("tokens_output",    IntegerType(),   True),
        StructField("error_message",    StringType(),    True),
        StructField("error_type",       StringType(),    True),
        StructField("output_summary",   StringType(),    True),
        StructField("job_run_id",       StringType(),    True),
        StructField("notebook_path",    StringType(),    True),
        StructField("user_or_service",  StringType(),    True),
        StructField("inserted_at",      TimestampType(), False),
    ])

    df = spark.createDataFrame(row, schema=schema)
    df.write.mode("append").saveAsTable(f"{control_table}.process_log")
    print(f"[LOG] {stage}/{sub_stage} → {status}")


def upsert_case_state(
    control_schema: str,
    *,
    case_id: str,
    message_id: str = None,
    thread_id: str = None,
    current_stage: str,
    current_status: str,
    last_successful_stage: str = None,
    retry_count: int = 0,
    is_reprocessable: bool = True,
    error_code: str = None,
    error_message: str = None,
):
    """Master case state. Updated with MERGE so retries are safe."""
    if not case_id:
        return
    spark = SparkSession.builder.getOrCreate()
    now = utc_now()
    row = [{
        "case_id":               case_id,
        "message_id":            message_id,
        "thread_id":             thread_id,
        "current_stage":         current_stage,
        "current_status":        current_status,
        "last_successful_stage": last_successful_stage,
        "retry_count":           retry_count,
        "is_reprocessable":      is_reprocessable,
        "error_code":            error_code,
        "error_message":         str(error_message)[:4000] if error_message else None,
        "created_at":            now,
        "updated_at":            now,
    }]
    schema = StructType([
        StructField("case_id",               StringType(),    False),
        StructField("message_id",            StringType(),    True),
        StructField("thread_id",             StringType(),    True),
        StructField("current_stage",         StringType(),    True),
        StructField("current_status",        StringType(),    True),
        StructField("last_successful_stage", StringType(),    True),
        StructField("retry_count",           IntegerType(),   True),
        StructField("is_reprocessable",      BooleanType(),   True),
        StructField("error_code",            StringType(),    True),
        StructField("error_message",         StringType(),    True),
        StructField("created_at",            TimestampType(), True),
        StructField("updated_at",            TimestampType(), True),
    ])
    df = spark.createDataFrame(row, schema=schema)
    tmp = f"_case_state_{uuid.uuid4().hex}"
    df.createOrReplaceTempView(tmp)
    spark.sql(f"""
        MERGE INTO {control_schema}.case_state AS t
        USING {tmp} AS s
        ON t.case_id = s.case_id
        WHEN MATCHED THEN UPDATE SET
            t.message_id = coalesce(s.message_id, t.message_id),
            t.thread_id = coalesce(s.thread_id, t.thread_id),
            t.current_stage = s.current_stage,
            t.current_status = s.current_status,
            t.last_successful_stage = coalesce(s.last_successful_stage, t.last_successful_stage),
            t.retry_count = coalesce(t.retry_count, 0) + coalesce(s.retry_count, 0),
            t.is_reprocessable = s.is_reprocessable,
            t.error_code = s.error_code,
            t.error_message = s.error_message,
            t.updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.catalog.dropTempView(tmp)


def enqueue_notification(
    gold_schema: str,
    *,
    case_id: str,
    thread_id: str = None,
    original_message_id: str = None,
    supplier_ruc: str = None,
    template: str,
    payload: dict | None = None,
    idempotency_suffix: str | None = None,
):
    """Inserts/updates a pending notification. Does not send email directly."""
    spark = SparkSession.builder.getOrCreate()
    now = utc_now()
    payload_text = json.dumps(payload or {}, ensure_ascii=False)
    natural_key = f"{case_id}|{original_message_id or ''}|{template}|{idempotency_suffix or ''}"
    notification_id = str(uuid.uuid5(uuid.NAMESPACE_URL, natural_key))
    row = [{
        "notification_id":      notification_id,
        "case_id":              case_id,
        "thread_id":            thread_id,
        "original_message_id":  original_message_id,
        "supplier_ruc":         supplier_ruc,
        "template":             template,
        "payload":              payload_text,
        "status":               "pending",
        "attempt_count":        0,
        "last_attempt_at":      None,
        "next_retry_at":        now,
        "error_message":        None,
        "created_at":           now,
        "sent_at":              None,
    }]
    schema = StructType([
        StructField("notification_id",      StringType(),    False),
        StructField("case_id",              StringType(),    False),
        StructField("thread_id",            StringType(),    True),
        StructField("original_message_id",  StringType(),    True),
        StructField("supplier_ruc",         StringType(),    True),
        StructField("template",             StringType(),    False),
        StructField("payload",              StringType(),    True),
        StructField("status",               StringType(),    False),
        StructField("attempt_count",        IntegerType(),   True),
        StructField("last_attempt_at",      TimestampType(), True),
        StructField("next_retry_at",        TimestampType(), True),
        StructField("error_message",        StringType(),    True),
        StructField("created_at",           TimestampType(), False),
        StructField("sent_at",              TimestampType(), True),
    ])
    df = spark.createDataFrame(row, schema=schema)
    merge_dataframe(df, f"{gold_schema}.notifications_pending", "t.notification_id = s.notification_id")
    print(f"[NOTIFICATION_QUEUE] {template} queued for case_id={case_id}")


def write_model_audit(
    control_schema: str,
    *,
    case_id: str,
    attachment_id: str,
    model_name: str,
    model_version: str = None,
    prompt_version: str = None,
    prompt_hash: str = None,
    tokens_input: int = 0,
    tokens_output: int = 0,
    latency_ms: int = None,
    confidence_score: float = None,
    extraction_ref: str = None,
    status: str = "success",
    error_type: str = None,
    error_message: str = None,
):
    spark = SparkSession.builder.getOrCreate()
    now = utc_now()
    row = [{
        "audit_id":         str(uuid.uuid4()),
        "case_id":          case_id,
        "attachment_id":    attachment_id,
        "model_name":       model_name,
        "model_version":    model_version,
        "prompt_version":   prompt_version,
        "prompt_hash":      prompt_hash,
        "tokens_input":     int(tokens_input or 0),
        "tokens_output":    int(tokens_output or 0),
        "latency_ms":       int(latency_ms or 0),
        "confidence_score": confidence_score,
        "extraction_ref":   extraction_ref,
        "status":           status,
        "error_type":       error_type,
        "error_message":    str(error_message)[:4000] if error_message else None,
        "created_at":       now,
    }]
    schema = StructType([
        StructField("audit_id",         StringType(),    False),
        StructField("case_id",          StringType(),    True),
        StructField("attachment_id",    StringType(),    True),
        StructField("model_name",       StringType(),    True),
        StructField("model_version",    StringType(),    True),
        StructField("prompt_version",   StringType(),    True),
        StructField("prompt_hash",      StringType(),    True),
        StructField("tokens_input",     IntegerType(),   True),
        StructField("tokens_output",    IntegerType(),   True),
        StructField("latency_ms",       IntegerType(),   True),
        StructField("confidence_score", DoubleType(),    True),
        StructField("extraction_ref",   StringType(),    True),
        StructField("status",           StringType(),    True),
        StructField("error_type",       StringType(),    True),
        StructField("error_message",    StringType(),    True),
        StructField("created_at",       TimestampType(), True),
    ])
    spark.createDataFrame(row, schema=schema).write.mode("append").saveAsTable(f"{control_schema}.model_audit")


def validate_extraction_fields(fields: dict) -> tuple[str, list[str]]:
    """Validates model/parser output. Returns (status, errors)."""
    doc_class = fields.get("doc_class") or "unknown"
    common_by_class = {
        "invoice": ["doc_number", "supplier_ruc", "customer_ruc", "currency", "total_amount"],
        "credit_note": ["doc_number", "supplier_ruc", "customer_ruc"],
        "purchase_order": ["doc_number"],
        "service_order": ["doc_number"],
        "despatch_note": ["doc_number"],
        "hes": ["doc_number"],
    }
    required = common_by_class.get(doc_class, ["doc_class"])
    errors = [f"missing_{k}" for k in required if fields.get(k) in (None, "", [])]

    # Defensive type normalization
    try:
        if fields.get("total_amount") not in (None, ""):
            fields["total_amount"] = float(str(fields["total_amount"]).replace(",", ""))
    except (ValueError, TypeError):
        errors.append("invalid_total_amount")
        fields["total_amount"] = None

    try:
        if fields.get("payment_days") not in (None, ""):
            fields["payment_days"] = int(fields["payment_days"])
    except (ValueError, TypeError):
        errors.append("invalid_payment_days")
        fields["payment_days"] = None

    status = "extracted" if not errors else "needs_review"
    return status, errors
