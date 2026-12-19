# Databricks notebook source
# ═══════════════════════════════════════════════════════
# 0. PARAMETERS — passed from BronzeValidateDocuments
# ═══════════════════════════════════════════════════════
CASE_ID         = dbutils.jobs.taskValues.get(taskKey="BronzeValidateDocuments", key="case_id")
MESSAGE_ID      = dbutils.jobs.taskValues.get(taskKey="BronzeValidateDocuments", key="message_id")
CONVERSATION_ID = dbutils.jobs.taskValues.get(taskKey="BronzeValidateDocuments", key="conversation_id")
REMITENTE       = dbutils.jobs.taskValues.get(taskKey="BronzeValidateDocuments", key="remitente")

print(f"case_id:         {CASE_ID}")
print(f"message_id:      {MESSAGE_ID}")
print(f"conversation_id: {CONVERSATION_ID}")
print(f"remitente:       {REMITENTE}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 1. IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys
import io
import re
import json
import uuid
import hashlib
from datetime import datetime, timezone

import fitz  

from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, LongType
)

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc/bronze")
from helpers import log_control

# ── ADLS credentials (move to Key Vault before production) ──
STORAGE_ACCOUNT = "adlsfabrikamsdapocdev001"
CLIENT_SECRET = dbutils.secrets.get(scope="fabrikam-kv", key="client-secret")
TENANT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="tenant-id")
CLIENT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="client-id")

# ── Catalog / schemas ──
CATALOG = "supplier_desk"
BRONZE  = f"{CATALOG}.bronze"
CONTROL = f"{CATALOG}.control"

# ── Target filesystem ──
CONSOLIDATE_FILESYSTEM = "consolidated"

# ── Formats to consolidate ──
MERGEABLE_FORMATS = {"pdf", "png", "jpg", "jpeg"}

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2. HELPERS
# ═══════════════════════════════════════════════════════
def get_adls_client(filesystem: str):
    credential = ClientSecretCredential(
        tenant_id=TENANT_ID,
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
    )
    service = DataLakeServiceClient(
        account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
        credential=credential,
    )
    return service.get_file_system_client(filesystem)


def get_file_client(filesystem: str, path: str):
    credential = ClientSecretCredential(
        tenant_id=TENANT_ID,
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
    )
    service = DataLakeServiceClient(
        account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
        credential=credential,
    )
    return service.get_file_system_client(filesystem).get_file_client(path)


def sanitize_remitente(value: str) -> str:
    if not value:
        return "unknown_sender"
    value = value.strip().lower()
    value = value.replace("@", "_")
    value = re.sub(r"[^a-z0-9._-]+", "_", value)
    value = re.sub(r"_+", "_", value).strip("._-")
    return value or "unknown_sender"


def parse_storage_path(full_path: str):
    """
    Converts:
      bronze/attachments/CASE.../file.pdf
    into:
      filesystem=bronze, relative_path=attachments/CASE.../file.pdf
    """
    if not full_path:
        raise ValueError("Empty path")

    parts = full_path.split("/", 1)
    filesystem = parts[0]
    relative_path = parts[1] if len(parts) > 1 else ""
    return filesystem, relative_path


def read_binary_from_adls(full_path: str) -> bytes:
    filesystem, relative_path = parse_storage_path(full_path)
    file_client = get_file_client(filesystem, relative_path)
    return file_client.download_file().readall()


def compute_md5(content: bytes) -> str:
    return hashlib.md5(content).hexdigest()


def add_image_as_pdf_page(target_doc: fitz.Document, image_bytes: bytes):
    """
    Inserts an image as a PDF page into the target document.
    """
    profile = fitz.image_profile(image_bytes)

    if not profile:
        raise ValueError("Could not read the image profile")

    width = profile.get("width", 1000)
    height = profile.get("height", 1000)

    page = target_doc.new_page(width=width, height=height)
    rect = fitz.Rect(0, 0, width, height)
    page.insert_image(rect, stream=image_bytes)

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. INITIAL VALIDATIONS
# ═══════════════════════════════════════════════════════
step_start = datetime.now(timezone.utc)
pipeline_ok = True
exit_reason = None
exit_status = "success"

log_control(
    CONTROL,
    stage="bronze",
    sub_stage="create_consolidate",
    status="started",
    message_id=MESSAGE_ID,
    case_id=CASE_ID,
    thread_id=CONVERSATION_ID
)

if not CASE_ID:
    pipeline_ok = False
    exit_reason = "missing_case_id"
    exit_status = "failed"

    log_control(
        CONTROL,
        stage="bronze",
        sub_stage="create_consolidate",
        status="failed",
        message_id=MESSAGE_ID,
        case_id=CASE_ID,
        thread_id=CONVERSATION_ID,
        error_message="empty case_id",
        error_type="validation",
        started_at=step_start
    )
    raise ValueError("empty case_id")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 4. GET CASE DATE AND VALID ATTACHMENTS
# ═══════════════════════════════════════════════════════
case_date_str = None
remitente_sanitizado = sanitize_remitente(REMITENTE)
attachments = []

if pipeline_ok:
    print("\n[STEP 4] Querying case metadata and valid attachments...")

    email_row = spark.sql(f"""
        SELECT
            case_id,
            message_id,
            thread_id,
            sender,
            received_at,
            ingested_at
        FROM {BRONZE}.emails_raw
        WHERE case_id = '{CASE_ID}'
        ORDER BY ingested_at DESC
        LIMIT 1
    """).first()

    if email_row and email_row["received_at"]:
        raw_received_at = str(email_row["received_at"])
        try:
            dt_case = datetime.fromisoformat(raw_received_at.replace("Z", "+00:00"))
        except Exception:
            dt_case = datetime.now(timezone.utc)
    else:
        dt_case = datetime.now(timezone.utc)

    case_date_str = dt_case.strftime("%Y_%m_%d")

    attachments_df = spark.sql(f"""
        SELECT
            attachment_id,
            case_id,
            message_id,
            nombre,
            extension,
            tamano_bytes,
            md5_hash,
            ruta_bronze,
            ingested_at
        FROM {BRONZE}.attachments_raw
        WHERE case_id = '{CASE_ID}'
          AND is_valid = true
          AND lower(extension) IN ('pdf', 'png', 'jpg', 'jpeg')
          AND ruta_bronze IS NOT NULL
        ORDER BY ingested_at ASC, nombre ASC
    """)

    attachments = [row.asDict() for row in attachments_df.collect()]
    print(f"Mergeable attachments found: {len(attachments)}")

    # ── Read the case XMLs (to upload to consolidated without merging) ──
    xml_df = spark.sql(f"""
        SELECT attachment_id, nombre, extension, ruta_bronze
        FROM {BRONZE}.attachments_raw
        WHERE case_id = '{CASE_ID}'
          AND is_valid = true
          AND lower(extension) = 'xml'
          AND ruta_bronze IS NOT NULL
        ORDER BY ingested_at ASC
    """)
    xml_files = [row.asDict() for row in xml_df.collect()]
    print(f"XMLs found: {len(xml_files)}")

    if len(attachments) == 0:
        pipeline_ok = False
        exit_reason = "no_mergeable_files"
        exit_status = "skipped"

        log_control(
            CONTROL,
            stage="bronze",
            sub_stage="create_consolidate",
            status="skipped",
            message_id=MESSAGE_ID,
            case_id=CASE_ID,
            thread_id=CONVERSATION_ID,
            output_summary={
                "reason": "no_mergeable_files",
                "allowed_extensions": list(MERGEABLE_FORMATS)
            },
            started_at=step_start
        )

        print("No PDFs or images to consolidate.")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. CONSOLIDATE PDFs + IMAGES INTO A SINGLE PDF
# ═══════════════════════════════════════════════════════
consolidated_pdf_bytes = None
consolidated_pdf_md5   = None
consolidated_pdf_path  = None
consolidated_pdf_name  = f"expediente_{CASE_ID}.pdf"
consolidated_xml_path  = None
consolidated_xml_name  = None
pdf_source_count       = 0
image_source_count     = 0

if pipeline_ok:
    print("\n[STEP 5] Consolidating documents into a single PDF with PyMuPDF...")

    merged_doc = fitz.open()

    failed_attachments = []
    try:
        for idx, att in enumerate(attachments, start=1):
            ext         = (att["extension"] or "").lower().strip()
            ruta_bronze = att["ruta_bronze"]
            nombre      = att["nombre"]

            print(f"Processing [{idx}/{len(attachments)}]: {nombre} ({ext})")
            try:
                file_content = read_binary_from_adls(ruta_bronze)

                if ext == "pdf":
                    try:
                        src_doc = fitz.open(stream=file_content, filetype="pdf")
                        if src_doc.page_count == 0:
                            raise ValueError("PDF has no pages")
                        merged_doc.insert_pdf(src_doc)
                        src_doc.close()
                        pdf_source_count += 1
                        print(f"PDF added ({src_doc.page_count if not src_doc.is_closed else '?'} pages)")
                    except Exception as e_pdf:
                        print(f"PDF could not be processed: {e_pdf} — skipped")
                        failed_attachments.append({"nombre": nombre, "error": str(e_pdf)})

                elif ext in {"png", "jpg", "jpeg"}:
                    try:
                        add_image_as_pdf_page(merged_doc, file_content)
                        image_source_count += 1
                        print(f"Image added")
                    except Exception as e_img:
                        print(f"Image could not be processed: {e_img} — skipped")
                        failed_attachments.append({"nombre": nombre, "error": str(e_img)})

            except Exception as e_read:
                print(f"Error reading {nombre}: {e_read} — skipped")
                failed_attachments.append({"nombre": nombre, "error": str(e_read)})

        if merged_doc.page_count == 0:
            raise ValueError(f"No valid document could be processed. Failed: {[f['nombre'] for f in failed_attachments]}")

        consolidated_pdf_bytes = merged_doc.tobytes(garbage=4, deflate=True)
        consolidated_pdf_md5   = compute_md5(consolidated_pdf_bytes)
        consolidated_pdf_path  = (
            f"consolidated/{remitente_sanitizado}/{case_date_str}/{CASE_ID}/{consolidated_pdf_name}"
        )

        if failed_attachments:
            print(f"{len(failed_attachments)} attachment(s) skipped due to errors:")
            for fa in failed_attachments:
                print(f"    - {fa['nombre']}: {fa['error']}")

        print(f"Total pages: {merged_doc.page_count}")
        print(f"Consolidated MD5: {consolidated_pdf_md5}")
        print(f"Final logical path: {consolidated_pdf_path}")

    except Exception as e:
        pipeline_ok = False
        exit_reason  = "pdf_merge_failed"
        exit_status  = "failed"

        log_control(
            CONTROL,
            stage="bronze",
            sub_stage="create_consolidate",
            status="failed",
            message_id=MESSAGE_ID,
            case_id=CASE_ID,
            thread_id=CONVERSATION_ID,
            error_message=str(e),
            error_type="processing",
            started_at=step_start
        )
        raise

    finally:
        merged_doc.close()

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. UPLOAD CONSOLIDATED PDF TO ADLS
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print("\n[STEP 6] Uploading consolidated PDF to ADLS...")

    try:
        relative_path = consolidated_pdf_path.split("/", 1)[1]
        fs_client_consolidate = get_adls_client(CONSOLIDATE_FILESYSTEM)
        file_client = fs_client_consolidate.get_file_client(relative_path)
        file_client.upload_data(consolidated_pdf_bytes, overwrite=True)

        file_size_bytes = len(consolidated_pdf_bytes)

        print(f"Consolidated PDF uploaded to: {consolidated_pdf_path}")
        print(f"Size: {file_size_bytes} bytes")

    except Exception as e:
        pipeline_ok = False
        exit_reason = "upload_consolidated_failed"
        exit_status = "failed"

        log_control(
            CONTROL,
            stage="bronze",
            sub_stage="create_consolidate",
            status="failed",
            message_id=MESSAGE_ID,
            case_id=CASE_ID,
            thread_id=CONVERSATION_ID,
            error_message=str(e),
            error_type="infrastructure",
            started_at=step_start
        )
        raise

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6.5. UPLOAD XML(s) TO THE CONSOLIDATED FOLDER
# ═══════════════════════════════════════════════════════
if pipeline_ok and xml_files:
    print("\n[STEP 6.5] Uploading XML(s) to the consolidated folder...")
    for xml_att in xml_files:
        try:
            xml_content = read_binary_from_adls(xml_att["ruta_bronze"])
            xml_nombre  = xml_att["nombre"]
            xml_rel     = f"{remitente_sanitizado}/{case_date_str}/{CASE_ID}/{xml_nombre}"

            fs_xml = get_adls_client(CONSOLIDATE_FILESYSTEM)
            fc_xml = fs_xml.get_file_client(xml_rel)
            fc_xml.upload_data(xml_content, overwrite=True)

            xml_full_path = f"consolidated/{xml_rel}"
            if consolidated_xml_path is None:
                consolidated_xml_path = xml_full_path
                consolidated_xml_name = xml_nombre
            print(f"  ✓ XML uploaded: {xml_full_path}")

        except Exception as e:
            print(f"  ✗ Error uploading XML {xml_att['nombre']}: {e}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 7. RECORD IN THE TRACEABILITY TABLE
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print("\n[STEP 7] Recording consolidated document metadata...")

    rows = [{
        "consolidated_id":         str(uuid.uuid4()),
        "case_id":                 CASE_ID,
        "message_id":              MESSAGE_ID,
        "thread_id":               CONVERSATION_ID,
        "sender":                  REMITENTE,
        "sender_sanitized":        remitente_sanitizado,
        "consolidated_pdf_name":   consolidated_pdf_name,
        "consolidated_pdf_path":   consolidated_pdf_path,
        "file_size_bytes":         len(consolidated_pdf_bytes),
        "file_md5":                consolidated_pdf_md5,
        "pdf_source_count":        pdf_source_count,
        "image_source_count":      image_source_count,
        "total_source_count":      len(attachments),
        "source_attachments_json": json.dumps([
            {
                "attachment_id": a["attachment_id"],
                "nombre": a["nombre"],
                "extension": a["extension"],
                "ruta_bronze": a["ruta_bronze"],
                "md5_hash": a["md5_hash"]
            }
            for a in attachments
        ]),
        "consolidated_xml_path":   consolidated_xml_path,
        "consolidated_xml_name":   consolidated_xml_name,
        "status":                  "created",
        "created_at":              datetime.now(timezone.utc),
    }]

    schema = StructType([
        StructField("consolidated_id",         StringType(),    False),
        StructField("case_id",                 StringType(),    False),
        StructField("message_id",              StringType(),    True),
        StructField("thread_id",               StringType(),    True),
        StructField("sender",                  StringType(),    True),
        StructField("sender_sanitized",        StringType(),    True),
        StructField("consolidated_pdf_name",   StringType(),    True),
        StructField("consolidated_pdf_path",   StringType(),    True),
        StructField("file_size_bytes",         LongType(),      True),
        StructField("file_md5",                StringType(),    True),
        StructField("pdf_source_count",        IntegerType(),   True),
        StructField("image_source_count",      IntegerType(),   True),
        StructField("total_source_count",      IntegerType(),   True),
        StructField("source_attachments_json", StringType(),    True),
        StructField("consolidated_xml_path",   StringType(),    True),
        StructField("consolidated_xml_name",   StringType(),    True),
        StructField("status",                  StringType(),    True),
        StructField("created_at",              TimestampType(), True),
    ])

    spark.createDataFrame(rows, schema=schema) \
        .write.mode("append") \
        .saveAsTable(f"{BRONZE}.case_consolidated_documents")

    print("Consolidated document metadata recorded.")

# COMMAND ----------


# ═══════════════════════════════════════════════════════
# 8. FINAL LOG
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    log_control(
        CONTROL,
        stage="bronze",
        sub_stage="create_consolidate",
        status="success",
        message_id=MESSAGE_ID,
        case_id=CASE_ID,
        thread_id=CONVERSATION_ID,
        output_summary={
            "consolidated_pdf_path": consolidated_pdf_path,
            "consolidated_xml_path": consolidated_xml_path,
            "pdf_source_count": pdf_source_count,
            "image_source_count": image_source_count,
            "total_source_count": len(attachments)
        },
        started_at=step_start
    )

    print("\nConsolidation completed successfully.")
    print(f"Final path: {consolidated_pdf_path}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 9. TASK VALUES FOR THE NEXT STEP
# ═══════════════════════════════════════════════════════
dbutils.jobs.taskValues.set(key="case_id",               value=CASE_ID or "")
dbutils.jobs.taskValues.set(key="message_id",            value=MESSAGE_ID or "")
dbutils.jobs.taskValues.set(key="conversation_id",       value=CONVERSATION_ID or "")
dbutils.jobs.taskValues.set(key="remitente",             value=REMITENTE or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_path", value=consolidated_pdf_path or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_name", value=consolidated_pdf_name or "")
dbutils.jobs.taskValues.set(key="consolidated_pdf_md5",  value=consolidated_pdf_md5 or "")
dbutils.jobs.taskValues.set(key="consolidated_status",   value=exit_status or "success")
dbutils.jobs.taskValues.set(key="consolidated_xml_path", value=consolidated_xml_path or "")
dbutils.jobs.taskValues.set(key="consolidated_xml_name", value=consolidated_xml_name or "")

print("\nTaskValues set.")