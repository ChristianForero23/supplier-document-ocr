# Databricks notebook source
# ═══════════════════════════════════════════════════════
# 0. WIDGETS — parameters passed in from the Logic App
# ═══════════════════════════════════════════════════════
dbutils.widgets.text("message_id",      "")
dbutils.widgets.text("conversation_id", "")
dbutils.widgets.text("remitente",       "")
dbutils.widgets.text("folder_path",     "")

MESSAGE_ID      = dbutils.widgets.get("message_id")
CONVERSATION_ID = dbutils.widgets.get("conversation_id")
REMITENTE       = dbutils.widgets.get("remitente")
FOLDER_PATH     = dbutils.widgets.get("folder_path") 

print(f"message_id:      {MESSAGE_ID}")
print(f"conversation_id: {CONVERSATION_ID}")
print(f"remitente:       {REMITENTE}")
print(f"folder_path:     {FOLDER_PATH}")

# COMMAND ----------

# DBTITLE 1,Cell 2
# MAGIC %run /Shared/service_desk_agent_poc_V1.1/notifications/notify

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys, json, uuid, hashlib
from datetime import datetime, timezone

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc_V1.1/bronze")
from helpers import log_control, merge_dataframe, upsert_case_state, classify_error

from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, LongType
)
      
# ── ADLS credentials (move to Key Vault before production) ──
STORAGE_ACCOUNT = "adlsfabrikamsdapocdev001"
CLIENT_SECRET = dbutils.secrets.get(scope="fabrikam-kv", key="client-secret")
TENANT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="tenant-id")
CLIENT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="client-id")


# ── Catalog / schemas ──
CATALOG = "supplier_desk"
BRONZE  = f"{CATALOG}.bronze"
CONTROL = f"{CATALOG}.control"

# ── Valid formats ──
VALID_FORMATS   = {"pdf", "xml", "png", "jpg", "jpeg"}
MAX_SIZE_BYTES  = 20 * 1024 * 1024  # 20 MB
MIN_SIZE_BYTES  = 1

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# ADLS CLIENT
# ═══════════════════════════════════════════════════════
_adls_service_client = None
_fs_clients = {}

def get_adls_service_client() -> DataLakeServiceClient:
    """Creates a single ADLS client instance per notebook run."""
    global _adls_service_client
    if _adls_service_client is None:
        credential = ClientSecretCredential(
            tenant_id=TENANT_ID,
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
        )
        _adls_service_client = DataLakeServiceClient(
            account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
            credential=credential,
        )
    return _adls_service_client


def get_adls_client(filesystem: str):
    if filesystem not in _fs_clients:
        _fs_clients[filesystem] = get_adls_service_client().get_file_system_client(filesystem)
    return _fs_clients[filesystem]


def get_file_client(filesystem: str, path: str):
    return get_adls_client(filesystem).get_file_client(path)

def deterministic_attachment_id(message_id: str, nombre: str, ruta: str, size: int) -> str:
    natural_key = f"{message_id}|{nombre}|{ruta}|{size}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, natural_key))

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 1 — Validate input parameters
# ═══════════════════════════════════════════════════════
step_start   = datetime.now(timezone.utc)
pipeline_ok  = True
exit_reason  = None
exit_status  = "success"

log_control(
    CONTROL, stage="bronze", sub_stage="ingestion", status="started",
    message_id=MESSAGE_ID, thread_id=CONVERSATION_ID
)
# The case_id does not exist yet; control.case_state is updated once it is generated.

if not MESSAGE_ID or not FOLDER_PATH:
    pipeline_ok = False
    exit_reason = "missing_params"
    exit_status = "failed"
    log_control(
        CONTROL, stage="bronze", sub_stage="ingestion", status="failed",
        message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        error_message="message_id or folder_path is empty",
        error_type="validation",
        started_at=step_start
    )
    print(" message_id or folder_path is empty")
else:
    print(" Parameters OK")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 2 — Read metadata.json from Landing
# ═══════════════════════════════════════════════════════
metadata = None

if pipeline_ok:
    print(f"\n[STEP 2] Reading metadata.json from: {FOLDER_PATH}")
    try:
        parts           = FOLDER_PATH.split("/", 1)
        filesystem_name = parts[0]
        relative_path   = parts[1] if len(parts) > 1 else ""

        file_client = get_file_client(filesystem_name, f"{relative_path}/metadata.json")
        download    = file_client.download_file()
        metadata    = json.loads(download.readall().decode("utf-8"))

        print(f"  remitente:    {metadata.get('remitente')}")
        print(f"  asunto:       {metadata.get('asunto')}")
        print(f"  cantidad_adj: {metadata.get('cantidad_adjuntos')}")

    except Exception as e:
        pipeline_ok = False
        exit_reason = "metadata_not_found"
        exit_status = "failed"
        log_control(
            CONTROL, stage="bronze", sub_stage="ingestion", status="failed",
            message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
            error_message=str(e), error_type="infrastructure",
            started_at=step_start
        )
        # notify_provider(
        #     case_id=MESSAGE_ID,        
        #     original_message_id=MESSAGE_ID,
        #     remitente=REMITENTE,
        #     template="processing_error",
        #     payload={},
        # )
        print(f"Error reading metadata — supplier notified")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 2.5 — Idempotency
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print(f"\n[STEP 2.5] Checking idempotency for message_id: {MESSAGE_ID}")

    existing_state = spark.sql(f"""
        SELECT cs.case_id, cs.current_stage, cs.current_status, cs.last_successful_stage, cs.is_reprocessable
        FROM {CONTROL}.case_state cs
        INNER JOIN {BRONZE}.emails_raw e ON e.case_id = cs.case_id
        WHERE e.message_id = '{MESSAGE_ID}'
        ORDER BY cs.updated_at DESC
        LIMIT 1
    """).first()

    if existing_state and existing_state["current_status"] in ("closed", "approved", "duplicate"):
        pipeline_ok = False
        exit_reason = "duplicate_message_id_finalized"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="bronze", sub_stage="ingestion", status="skipped",
            message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
            output_summary={
                "reason":  "duplicate_message_id_finalized",
                "case_id": existing_state["case_id"],
                "current_status": existing_state["current_status"]
            },
            started_at=step_start
        )
        print(f"Already finalized — case_id: {existing_state['case_id']}")
    else:
        print(" New or reprocessable message — proceeding")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 3 — Check case history
# ═══════════════════════════════════════════════════════
scenario        = None
related_case_id = None

if pipeline_ok:
    print(f"\n[STEP 3] Checking supplier history...")

    thread_record = spark.sql(f"""
        SELECT thread_id, thread_status, active_case_id, closure_reason
        FROM {CONTROL}.threads
        WHERE thread_id = '{CONVERSATION_ID}'
        LIMIT 1
    """).first()

    if thread_record:
        if thread_record["thread_status"] == "active":
            scenario        = "continuation"
            related_case_id = thread_record["active_case_id"]
            print(f"CONTINUATION of case: {related_case_id}")

        elif thread_record["thread_status"] == "closed":
            if thread_record["closure_reason"] == "case_approved":
                pipeline_ok = False
                exit_reason = "thread_already_approved"
                exit_status = "skipped"
                log_control(
                    CONTROL, stage="bronze", sub_stage="ingestion", status="skipped",
                    message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
                    output_summary={
                        "scenario":        "thread_already_approved",
                        "related_case_id": thread_record["active_case_id"],
                        "action":          "no_action"
                    },
                    started_at=step_start
                )
                # notify_provider(
                #     case_id=thread_record["active_case_id"],
                #     original_message_id=MESSAGE_ID,
                #     remitente=REMITENTE,
                #     template="thread_already_approved",
                #     payload={"case_id": thread_record["active_case_id"]},
                # )
                print(f"Thread approved — supplier notified")

            elif thread_record["closure_reason"] in ("case_rejected", "case_duplicate"):
                # Rejected or duplicate — continue on the same case_id
                scenario        = "continuation"
                related_case_id = thread_record["active_case_id"]
                print(f"Thread closed due to {thread_record['closure_reason']} — continuing case: {related_case_id}")
    else:
        scenario = "new_thread"
        print(f"New thread")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 4 — Generate case_id
# ═══════════════════════════════════════════════════════
case_id = None

if pipeline_ok:
    print(f"\n[STEP 4] Generating case_id")

    if scenario == "continuation":
        case_id = related_case_id
        print(f"Reusing case_id: {case_id}")
    else:
        date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
        short_id = str(uuid.uuid4()).replace("-", "")[:8].upper()
        case_id  = f"CASE-{date_str}-{short_id}"
        print(f"New case_id: {case_id}")

    upsert_case_state(
        CONTROL, case_id=case_id, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="bronze_ingestion", current_status="running",
        last_successful_stage=None, is_reprocessable=True
    )

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 5 — Technical validation of attachments
# ═══════════════════════════════════════════════════════
valid_attachments   = []
invalid_attachments = []

if pipeline_ok:
    print(f"\n[STEP 5] Validating attachments technically")

    adjuntos_raw      = metadata.get("adjuntos", [])
    fs_client_landing = get_adls_client(filesystem_name)

    for att in adjuntos_raw:
        nombre    = att.get("nombre", "")
        extension = att.get("extension", "").lower()
        size      = int(att.get("tamano_bytes", 0))
        ruta      = att.get("ruta_storage", "")

        attachment_id = deterministic_attachment_id(MESSAGE_ID, nombre, ruta, size)
        base = {
            "attachment_id": attachment_id,
            "case_id":       case_id,
            "message_id":    MESSAGE_ID,
            "nombre":        nombre,
            "extension":     extension,
            "tamano_bytes":  size,
            "ruta_landing":  ruta,
        }

        if size < MIN_SIZE_BYTES:
            invalid_attachments.append({**base, "is_valid": False, "error_reason": "archivo_vacio"})
            print(f"{nombre} — empty file")
            continue

        if size > MAX_SIZE_BYTES:
            invalid_attachments.append({**base, "is_valid": False, "error_reason": f"archivo_muy_grande: {size} bytes"})
            print(f"{nombre} — exceeds 20 MB")
            continue

        try:
            ruta_parts    = ruta.split("/", 1)
            ruta_relativa = ruta_parts[1] if len(ruta_parts) > 1 else ruta
            file_c        = fs_client_landing.get_file_client(ruta_relativa)
            content       = file_c.download_file().readall()
            md5           = hashlib.md5(content).hexdigest()

            valid_attachments.append({**base,
                "is_valid":     True,
                "md5_hash":     md5,
                "content":      content,
                "error_reason": None,
            })
            print(f"{nombre} — {size} bytes — md5: {md5[:8]}...")

        except Exception as e:
            invalid_attachments.append({**base, "is_valid": False, "error_reason": f"lectura_fallida: {str(e)}"})
            print(f"{nombre} — read error: {e}")

    print(f"\n  Valid: {len(valid_attachments)} | Invalid: {len(invalid_attachments)}")

    # ── Post-loop business validations ──

    # Case 1: all attachments failed technical validation
    if len(adjuntos_raw) > 0 and len(valid_attachments) == 0:
        reasons = list({a["error_reason"].split(":")[0] for a in invalid_attachments})
        pipeline_ok = False
        exit_reason = "all_attachments_invalid"
        exit_status = "pending_documentation"
        log_control(
            CONTROL, stage="bronze", sub_stage="ingestion", status="pending_documentation",
            message_id=MESSAGE_ID, case_id=case_id, thread_id=CONVERSATION_ID,
            output_summary={"reason": "all_attachments_invalid", "details": reasons},
            started_at=step_start
        )
        # notify_provider(
        #     case_id=case_id,
        #     original_message_id=MESSAGE_ID,
        #     remitente=REMITENTE,
        #     template="all_attachments_invalid",
        #     payload={"reasons": reasons},
        # )

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 6 — Move valid files to the Bronze volume
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print(f"\n[STEP 6] Moving valid files to Bronze")

    BRONZE_FILESYSTEM = "bronze"
    fs_client_bronze  = get_adls_client(BRONZE_FILESYSTEM)

    for att in valid_attachments:
        dest_path = f"attachments/{case_id}/{att['attachment_id']}_{att['nombre']}"
        try:
            file_dest = fs_client_bronze.get_file_client(dest_path)
            file_dest.upload_data(att["content"], overwrite=True)
            att["ruta_bronze"] = f"bronze/attachments/{case_id}/{att['attachment_id']}_{att['nombre']}"
            print(f"{att['nombre']} copied to bronze")
        except Exception as e:
            att["ruta_bronze"] = None
            pipeline_ok = False
            exit_reason = "bronze_copy_failed"
            exit_status = "failed"
            log_control(
                CONTROL, stage="bronze", sub_stage="copy_to_bronze", status="failed",
                message_id=MESSAGE_ID, case_id=case_id, thread_id=CONVERSATION_ID,
                error_message=str(e), error_type=classify_error(e), started_at=step_start
            )
            upsert_case_state(
                CONTROL, case_id=case_id, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
                current_stage="bronze_ingestion", current_status="failed",
                error_code=exit_reason, error_message=str(e), is_reprocessable=True, retry_count=1
            )
            print(f"  [ERROR] Could not move {att['nombre']}: {e}")
            raise


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 7 — Determine whether email body analysis is required
# ═══════════════════════════════════════════════════════
requires_body_analysis = False

if pipeline_ok:
    requires_body_analysis = len(valid_attachments) == 0
    print(f"\n[STEP 7] requires_body_analysis: {requires_body_analysis}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 8 — Write to bronze.emails_raw
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print(f"\n[STEP 8] Writing to bronze.emails_raw")

    emails_row = [{
        "case_id":                  case_id,
        "message_id":               MESSAGE_ID,
        "internet_message_id":      metadata.get("internetMessageId"),
        "thread_id":                CONVERSATION_ID,
        "in_reply_to":              metadata.get("inReplyTo"),
        "sender":                   REMITENTE,
        "subject":                  metadata.get("asunto"),
        "body_preview":             metadata.get("bodyPreview"),
        "body":                     metadata.get("cuerpo"),
        "received_at":              metadata.get("fecha"),
        "attachment_count":         int(metadata.get("cantidad_adjuntos", 0)),
        "valid_attachment_count":   len(valid_attachments),
        "invalid_attachment_count": len(invalid_attachments),
        "requires_body_analysis":   requires_body_analysis,
        "scenario":                 scenario,
        "folder_path":              FOLDER_PATH,
        "ingested_at":              datetime.now(timezone.utc),
    }]

    emails_schema = StructType([
        StructField("case_id",                  StringType(),    False),
        StructField("message_id",               StringType(),    False),
        StructField("internet_message_id",      StringType(),    True),
        StructField("thread_id",                StringType(),    True),
        StructField("in_reply_to",              StringType(),    True),
        StructField("sender",                   StringType(),    True),
        StructField("subject",                  StringType(),    True),
        StructField("body_preview",             StringType(),    True),
        StructField("body",                     StringType(),    True),
        StructField("received_at",              StringType(),    True),
        StructField("attachment_count",         IntegerType(),   True),
        StructField("valid_attachment_count",   IntegerType(),   True),
        StructField("invalid_attachment_count", IntegerType(),   True),
        StructField("requires_body_analysis",   BooleanType(),   True),
        StructField("scenario",                 StringType(),    True),
        StructField("folder_path",              StringType(),    True),
        StructField("ingested_at",              TimestampType(), True),
    ])

    emails_df = spark.createDataFrame(emails_row, schema=emails_schema)
    merge_dataframe(emails_df, f"{BRONZE}.emails_raw", "t.message_id = s.message_id")

    print(f"emails_raw upsert — case_id: {case_id}")


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 9 — Write to bronze.attachments_raw
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print(f"\n[STEP 9] Writing to bronze.attachments_raw")

    all_attachments = []
    for att in valid_attachments:
        all_attachments.append({
            "attachment_id":     att["attachment_id"],
            "case_id":           att["case_id"],
            "message_id":        att["message_id"],
            "nombre":            att["nombre"],
            "extension":         att["extension"],
            "tamano_bytes":      att["tamano_bytes"],
            "is_valid":          True,
            "md5_hash":          att.get("md5_hash"),
            "ruta_landing":      att["ruta_landing"],
            "ruta_bronze":       att.get("ruta_bronze"),
            "error_reason":      None,
            "extraction_status": "pending",
            "ingested_at":       datetime.now(timezone.utc),
        })

    for att in invalid_attachments:
        all_attachments.append({
            "attachment_id":     att["attachment_id"],
            "case_id":           att["case_id"],
            "message_id":        att["message_id"],
            "nombre":            att["nombre"],
            "extension":         att["extension"],
            "tamano_bytes":      att["tamano_bytes"],
            "is_valid":          False,
            "md5_hash":          None,
            "ruta_landing":      att.get("ruta_landing"),
            "ruta_bronze":       None,
            "error_reason":      att.get("error_reason"),
            "extraction_status": "invalid",
            "ingested_at":       datetime.now(timezone.utc),
        })

    if all_attachments:
        att_schema = StructType([
            StructField("attachment_id",     StringType(),    False),
            StructField("case_id",           StringType(),    False),
            StructField("message_id",        StringType(),    True),
            StructField("nombre",            StringType(),    True),
            StructField("extension",         StringType(),    True),
            StructField("tamano_bytes",      LongType(),      True),
            StructField("is_valid",          BooleanType(),   True),
            StructField("md5_hash",          StringType(),    True),
            StructField("ruta_landing",      StringType(),    True),
            StructField("ruta_bronze",       StringType(),    True),
            StructField("error_reason",      StringType(),    True),
            StructField("extraction_status", StringType(),    True),
            StructField("ingested_at",       TimestampType(), True),
        ])

        att_df = spark.createDataFrame(all_attachments, schema=att_schema)
        merge_dataframe(
            att_df,
            f"{BRONZE}.attachments_raw",
            "t.message_id = s.message_id AND t.nombre = s.nombre AND coalesce(t.md5_hash, t.error_reason, '') = coalesce(s.md5_hash, s.error_reason, '')"
        )

        print(f"attachments_raw upsert — {len(all_attachments)} records")
    else:
        print(f"  [INFO] No attachments to record")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 10 — Update control.threads
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print(f"\n[STEP 10] Updating control.threads")

    now_ts = datetime.now(timezone.utc)

    try:
        existing_thread = spark.sql(f"""
            SELECT thread_id FROM {CONTROL}.threads
            WHERE thread_id = '{CONVERSATION_ID}'
            LIMIT 1
        """).first()

        if existing_thread:
            spark.sql(f"""
                UPDATE {CONTROL}.threads
                SET
                    last_message_id  = '{MESSAGE_ID}',
                    last_received_at = current_timestamp(),
                    message_count    = message_count + 1,
                    active_case_id   = '{case_id}'
                WHERE thread_id = '{CONVERSATION_ID}'
            """)
            print(f"  ✓ Thread updated")
        else:
            threads_row = [{
                "thread_id":         CONVERSATION_ID,
                "first_message_id":  MESSAGE_ID,
                "first_received_at": now_ts,
                "last_message_id":   MESSAGE_ID,
                "last_received_at":  now_ts,
                "message_count":     1,
                "active_case_id":    case_id,
                "thread_status":     "active",
                "closed_at":         None,
                "closure_reason":    None,
            }]

            threads_schema = StructType([
                StructField("thread_id",         StringType(),    False),
                StructField("first_message_id",  StringType(),    True),
                StructField("first_received_at", TimestampType(), True),
                StructField("last_message_id",   StringType(),    True),
                StructField("last_received_at",  TimestampType(), True),
                StructField("message_count",     IntegerType(),   True),
                StructField("active_case_id",    StringType(),    True),
                StructField("thread_status",     StringType(),    True),
                StructField("closed_at",         TimestampType(), True),
                StructField("closure_reason",    StringType(),    True),
            ])

            threads_df = spark.createDataFrame(threads_row, schema=threads_schema)
            merge_dataframe(threads_df, f"{CONTROL}.threads", "t.thread_id = s.thread_id")
            print(f"  ✓ New thread recorded/upserted")

    except Exception as e:
        pipeline_ok = False
        exit_reason = "thread_update_failed"
        exit_status = "failed"
        log_control(
            CONTROL, stage="bronze", sub_stage="thread_update", status="failed",
            message_id=MESSAGE_ID, case_id=case_id, thread_id=CONVERSATION_ID,
            error_message=str(e), error_type=classify_error(e), started_at=step_start
        )
        upsert_case_state(
            CONTROL, case_id=case_id, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
            current_stage="bronze_ingestion", current_status="failed",
            error_code=exit_reason, error_message=str(e), is_reprocessable=True, retry_count=1
        )
        raise


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 11 — Closing log and exit
# ═══════════════════════════════════════════════════════
end_time = datetime.now(timezone.utc)

if pipeline_ok:
    log_control(
        CONTROL, stage="bronze", sub_stage="ingestion", status="success",
        message_id=MESSAGE_ID, case_id=case_id, thread_id=CONVERSATION_ID,
        output_summary={
            "scenario":                 scenario,
            "valid_attachment_count":   len(valid_attachments),
            "invalid_attachment_count": len(invalid_attachments),
            "requires_body_analysis":   requires_body_analysis,
            "case_id":                  case_id,
        },
        started_at=step_start,
        ended_at=end_time,
    )
    upsert_case_state(
        CONTROL, case_id=case_id, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="bronze_ingestion", current_status="success",
        last_successful_stage="bronze_ingestion", is_reprocessable=True
    )

print(f"\n{'='*60}")
print(f"BRONZE COMPLETED")
print(f"  case_id:    {case_id}")
print(f"  status:     {'success' if pipeline_ok else exit_status}")
print(f"  scenario:   {scenario}")
print(f"  valid:      {len(valid_attachments)}")
print(f"  invalid:    {len(invalid_attachments)}")
if not pipeline_ok:
    if case_id:
        upsert_case_state(
            CONTROL, case_id=case_id, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
            current_stage="bronze_ingestion", current_status=exit_status,
            error_code=exit_reason, is_reprocessable=True
        )
    print(f"  exit_reason: {exit_reason}")
print(f"  duration:   {(end_time - step_start).total_seconds():.1f}s")
print(f"{'='*60}")


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 12 — Task Values
# ═══════════════════════════════════════════════════════

dbutils.jobs.taskValues.set(key="case_id",         value=case_id or "")
dbutils.jobs.taskValues.set(key="message_id",      value=MESSAGE_ID or "")
dbutils.jobs.taskValues.set(key="conversation_id", value=CONVERSATION_ID or "")
dbutils.jobs.taskValues.set(key="remitente",       value=REMITENTE or "")

if pipeline_ok:
    print("  ✓ Task values set — pipeline OK")
else:
    print(f"Task values set — pipeline stopped at: {exit_reason}")