# Databricks notebook source
# ═══════════════════════════════════════════════════════
# 0. PARAMETERS
# ═══════════════════════════════════════════════════════
# This notebook consumes the gold.notifications_pending queue.
# It can run in two ways:
#   1) As the task following GoldApplyBusinessRules: processes only the current case_id.
#   2) As an independent scheduled job: processes the whole pending queue.

try:
    dbutils.widgets.text("case_id", "")
    dbutils.widgets.text("message_id", "")
    dbutils.widgets.text("conversation_id", "")
    dbutils.widgets.text("remitente", "")
    dbutils.widgets.text("notification_batch_limit", "50")
    dbutils.widgets.text("max_attempts", "3")
    dbutils.widgets.dropdown("only_current_case", "true", ["true", "false"])
    dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
except Exception:
    pass


def _safe_task_value(task_key: str, key: str, default: str = "") -> str:
    """Gets taskValues if the notebook runs inside a Job; otherwise uses the default."""
    try:
        return dbutils.jobs.taskValues.get(taskKey=task_key, key=key, default=default, debugValue=default)
    except Exception:
        return default


def _safe_widget(key: str, default: str = "") -> str:
    try:
        value = dbutils.widgets.get(key)
        return value if value is not None else default
    except Exception:
        return default


def _to_bool(value, default: bool = False) -> bool:
    if value is None:
        return default
    return str(value).strip().lower() in ("true", "1", "yes", "y", "si", "sí")


# Prefer taskValues from the first job step, but allow manual runs with widgets.
CASE_ID         = _safe_task_value("BronzeValidateDocuments", "case_id", _safe_widget("case_id", ""))
MESSAGE_ID      = _safe_task_value("BronzeValidateDocuments", "message_id", _safe_widget("message_id", ""))
CONVERSATION_ID = _safe_task_value("BronzeValidateDocuments", "conversation_id", _safe_widget("conversation_id", ""))
REMITENTE       = _safe_task_value("BronzeValidateDocuments", "remitente", _safe_widget("remitente", ""))

# These values are propagated if they exist. They are not needed to send notifications,
# but are kept available for a possible later step.
CONSOLIDATED_PDF_PATH = _safe_task_value("BronzeCreateConsolidated", "consolidated_pdf_path", "")
CONSOLIDATED_PDF_NAME = _safe_task_value("BronzeCreateConsolidated", "consolidated_pdf_name", "")
CONSOLIDATED_PDF_MD5  = _safe_task_value("BronzeCreateConsolidated", "consolidated_pdf_md5", "")
CONSOLIDATED_STATUS   = _safe_task_value("BronzeCreateConsolidated", "consolidated_status", "")

BATCH_LIMIT       = int(_safe_widget("notification_batch_limit", "50") or "50")
MAX_ATTEMPTS      = int(_safe_widget("max_attempts", "3") or "3")
ONLY_CURRENT_CASE = _to_bool(_safe_widget("only_current_case", "true"), True)
DRY_RUN           = _to_bool(_safe_widget("dry_run", "false"), False)

print(f"case_id:           {CASE_ID}")
print(f"message_id:        {MESSAGE_ID}")
print(f"conversation_id:   {CONVERSATION_ID}")
print(f"remitente:         {REMITENTE}")
print(f"batch_limit:       {BATCH_LIMIT}")
print(f"max_attempts:      {MAX_ATTEMPTS}")
print(f"only_current_case: {ONLY_CURRENT_CASE}")
print(f"dry_run:           {DRY_RUN}")

# COMMAND ----------

# MAGIC %run /Shared/service_desk_agent_poc_V1.1/notifications/notify

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 1. IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys
import json
import traceback
from datetime import datetime, timezone, timedelta

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc_V1.1/bronze")
from helpers import log_control, classify_error

CATALOG = "supplier_desk"
BRONZE  = f"{CATALOG}.bronze"
GOLD    = f"{CATALOG}.gold"
CONTROL = f"{CATALOG}.control"

step_start = datetime.now(timezone.utc)

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2. LOCAL HELPERS
# ═══════════════════════════════════════════════════════
def sql_str(value):
    """Converts a Python value into a safe SQL literal for simple strings."""
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def sql_ts(value: datetime):
    if value is None:
        return "NULL"
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return "TIMESTAMP '" + value.strftime("%Y-%m-%d %H:%M:%S") + "'"


def safe_json_loads(value):
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def get_recipient(notification_row, payload: dict) -> str:
    """Resolves the recipient without relying on the queue having a 'to' column."""
    for key in ("to", "recipient", "remitente", "sender"):
        value = payload.get(key)
        if value:
            return value

    if REMITENTE:
        return REMITENTE

    original_message_id = notification_row["original_message_id"]
    case_id = notification_row["case_id"]

    if original_message_id:
        row = spark.sql(f"""
            SELECT sender
            FROM {BRONZE}.emails_raw
            WHERE message_id = {sql_str(original_message_id)}
            ORDER BY ingested_at DESC
            LIMIT 1
        """).first()
        if row and row["sender"]:
            return row["sender"]

    if case_id:
        row = spark.sql(f"""
            SELECT sender
            FROM {BRONZE}.emails_raw
            WHERE case_id = {sql_str(case_id)}
            ORDER BY ingested_at DESC
            LIMIT 1
        """).first()
        if row and row["sender"]:
            return row["sender"]

    return None


def mark_processing(notification_id: str):
    if DRY_RUN:
        return
    spark.sql(f"""
        UPDATE {GOLD}.notifications_pending
        SET status          = 'processing',
            attempt_count   = coalesce(attempt_count, 0) + 1,
            last_attempt_at = current_timestamp(),
            error_message   = NULL
        WHERE notification_id = {sql_str(notification_id)}
          AND status IN ('pending', 'retrying')
    """)


def mark_sent(notification_id: str):
    if DRY_RUN:
        return
    spark.sql(f"""
        UPDATE {GOLD}.notifications_pending
        SET status        = 'sent',
            sent_at       = current_timestamp(),
            next_retry_at = NULL,
            error_message = NULL
        WHERE notification_id = {sql_str(notification_id)}
    """)


def mark_failed_or_retry(notification_id: str, attempts_after_call: int, error_message: str):
    if DRY_RUN:
        return

    clean_error = str(error_message or "Error sending notification")[:4000]

    if attempts_after_call >= MAX_ATTEMPTS:
        new_status = "failed"
        next_retry = None
    else:
        new_status = "retrying"
        backoff_minutes = min(60, 2 ** max(0, attempts_after_call - 1))
        next_retry = datetime.now(timezone.utc) + timedelta(minutes=backoff_minutes)

    spark.sql(f"""
        UPDATE {GOLD}.notifications_pending
        SET status        = {sql_str(new_status)},
            next_retry_at = {sql_ts(next_retry)},
            error_message = {sql_str(clean_error)}
        WHERE notification_id = {sql_str(notification_id)}
    """)

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. READ PENDING NOTIFICATIONS
# ═══════════════════════════════════════════════════════
case_filter = ""
if ONLY_CURRENT_CASE and CASE_ID:
    case_filter = f"AND case_id = {sql_str(CASE_ID)}"

pending_df = spark.sql(f"""
    SELECT
        notification_id,
        case_id,
        thread_id,
        original_message_id,
        supplier_ruc,
        template,
        payload,
        status,
        coalesce(attempt_count, 0) AS attempt_count,
        created_at,
        next_retry_at
    FROM {GOLD}.notifications_pending
    WHERE status IN ('pending', 'retrying')
      AND coalesce(attempt_count, 0) < {MAX_ATTEMPTS}
      AND (next_retry_at IS NULL OR next_retry_at <= current_timestamp())
      {case_filter}
    ORDER BY created_at ASC
    LIMIT {BATCH_LIMIT}
""")

pending_notifications = pending_df.collect()

print(f"\n[STEP 3] Notifications ready to process: {len(pending_notifications)}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 4. PROCESS QUEUE
# ═══════════════════════════════════════════════════════
sent_count = 0
retrying_count = 0
failed_count = 0
skipped_count = 0
errors = []
processed_ids = []

for n in pending_notifications:
    notification_id = n["notification_id"]
    case_id = n["case_id"]
    template = n["template"]
    payload = safe_json_loads(n["payload"])
    attempts_after_call = int(n["attempt_count"] or 0) + 1

    print(f"\n[NOTIFICATION] {notification_id}")
    print(f"  case_id:  {case_id}")
    print(f"  template: {template}")
    print(f"  attempt:  {attempts_after_call}/{MAX_ATTEMPTS}")

    try:
        recipient = get_recipient(n, payload)
        if not recipient:
            raise ValueError("Could not resolve the notification recipient")

        print(f"  to:       {recipient}")

        mark_processing(notification_id)

        ok = notify_provider(
            case_id=case_id,
            original_message_id=n["original_message_id"] or MESSAGE_ID or "",
            remitente=recipient,
            template=template,
            payload=payload,
            dry_run=DRY_RUN,
        )

        if ok:
            mark_sent(notification_id)
            sent_count += 1
            processed_ids.append(notification_id)
            print("  ✓ Notification sent" if not DRY_RUN else "  ✓ DRY RUN validated")
        else:
            error_message = "notify_provider returned False"
            mark_failed_or_retry(notification_id, attempts_after_call, error_message)
            if attempts_after_call >= MAX_ATTEMPTS:
                failed_count += 1
            else:
                retrying_count += 1
            errors.append({"notification_id": notification_id, "error": error_message})
            print(f"  ✗ {error_message}")

    except Exception as e:
        error_message = str(e)
        error_type = classify_error(e)
        mark_failed_or_retry(notification_id, attempts_after_call, f"{error_type}: {error_message}")

        if attempts_after_call >= MAX_ATTEMPTS:
            failed_count += 1
        else:
            retrying_count += 1

        errors.append({
            "notification_id": notification_id,
            "error_type": error_type,
            "error": error_message,
        })
        print(f"  ✗ Error: {error_message}")
        print(traceback.format_exc())

if not pending_notifications:
    skipped_count = 0

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. CLOSING LOG
# ═══════════════════════════════════════════════════════
end_time = datetime.now(timezone.utc)

if failed_count > 0:
    exit_status = "failed"
elif retrying_count > 0:
    exit_status = "partial_retrying"
elif sent_count > 0:
    exit_status = "success"
else:
    exit_status = "no_pending_notifications"

summary = {
    "only_current_case": ONLY_CURRENT_CASE,
    "dry_run": DRY_RUN,
    "batch_limit": BATCH_LIMIT,
    "max_attempts": MAX_ATTEMPTS,
    "total_selected": len(pending_notifications),
    "sent_count": sent_count,
    "retrying_count": retrying_count,
    "failed_count": failed_count,
    "skipped_count": skipped_count,
    "processed_ids": processed_ids,
    "errors": errors[:20],
}

log_control(
    CONTROL,
    stage="gold",
    sub_stage="notification_consumer",
    status=exit_status,
    message_id=MESSAGE_ID or None,
    case_id=CASE_ID or None,
    thread_id=CONVERSATION_ID or None,
    error_message=json.dumps(errors[:5], ensure_ascii=False) if errors else None,
    error_type="notification_error" if errors else None,
    output_summary=summary,
    started_at=step_start,
    ended_at=end_time,
)

print(f"\n{'='*60}")
print("GOLD NOTIFICATION CONSUMER COMPLETED")
print(f"  status:             {exit_status}")
print(f"  selected:           {len(pending_notifications)}")
print(f"  sent:               {sent_count}")
print(f"  retrying:           {retrying_count}")
print(f"  failed:             {failed_count}")
print(f"  dry_run:            {DRY_RUN}")
print(f"  duration:           {(end_time - step_start).total_seconds():.1f}s")
print(f"{'='*60}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. TASK VALUES FOR A POSSIBLE NEXT STEP
# ═══════════════════════════════════════════════════════
# Not required if this notebook is the last step of the job.
# Kept for traceability and to allow a later step.
dbutils.jobs.taskValues.set(key="case_id",               value=CASE_ID or "")
dbutils.jobs.taskValues.set(key="message_id",            value=MESSAGE_ID or "")
dbutils.jobs.taskValues.set(key="conversation_id",       value=CONVERSATION_ID or "")
dbutils.jobs.taskValues.set(key="remitente",             value=REMITENTE or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_path", value=CONSOLIDATED_PDF_PATH or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_name", value=CONSOLIDATED_PDF_NAME or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_md5",  value=CONSOLIDATED_PDF_MD5 or "")
dbutils.jobs.taskValues.set(key="consolidated_status",   value=CONSOLIDATED_STATUS or "")
dbutils.jobs.taskValues.set(key="notification_status",   value=exit_status or "")
dbutils.jobs.taskValues.set(key="notifications_selected", value=str(len(pending_notifications)))
dbutils.jobs.taskValues.set(key="notifications_sent",     value=str(sent_count))
dbutils.jobs.taskValues.set(key="notifications_retrying", value=str(retrying_count))
dbutils.jobs.taskValues.set(key="notifications_failed",   value=str(failed_count))

print("\nTaskValues set.")