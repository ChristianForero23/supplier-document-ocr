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
import os
import re
import io
import hashlib
from datetime import datetime, timezone

from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient
from azure.core.exceptions import ResourceNotFoundError

from pyspark.sql import functions as F

from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

from datetime import datetime, timezone, timedelta

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc_V1.1/bronze")
from helpers import log_control, upsert_case_state, classify_error

# ── ADLS credentials: same pattern used by the other notebooks ──
STORAGE_ACCOUNT = "adlsfabrikamsdapocdev001"
CLIENT_SECRET = dbutils.secrets.get(scope="fabrikam-kv", key="client-secret")
TENANT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="tenant-id")
CLIENT_ID  = dbutils.secrets.get(scope="fabrikam-kv", key="client-id")

# ── Catalog / schemas ──
CATALOG = "supplier_desk"
GOLD    = f"{CATALOG}.gold"
CONTROL = f"{CATALOG}.control"

# ── Source table ──
GOLD_CASES_TABLE = f"{GOLD}.cases"

# ── ADLS destination ──
GOLD_FILESYSTEM = "gold"
OUTPUT_DIR      = "exports/comprobantes"

# ── Daily date in the Lima time zone, computed from UTC ──
LIMA_TZ = timezone(timedelta(hours=-5), name="America/Lima")
RUN_UTC     = datetime.now(timezone.utc)
RUN_LIMA  = RUN_UTC.astimezone(LIMA_TZ)
REPORT_DATE = RUN_LIMA.strftime("%Y_%m_%d")

EXCEL_REPORT_NAME = f"reporte_comprobantes_{REPORT_DATE}.xlsx"

REPORT_DATE    = RUN_LIMA.strftime("%Y_%m_%d")
EXCEL_REPORT_NAME = f"reporte_comprobantes_{REPORT_DATE}.xlsx"

# ── Exact Excel columns (Spanish headers kept: they are read back from existing daily files) ──
EXCEL_COLUMNS = [
    "CASE ID",
    "PROVEEDOR",
    "RUC",
    "TIPO COMPROB",
    "SERIE",
    "NUMERO",
    "EMISIÓN",
    "MONTO",
    "MONEDA",
    "OC",
    "GUIA REMISIÓN",
    "HES",
    "DIAS PAGO",
    "ESTADO",
    "EXPEDIENTE PDF",
    "XML FACTURA",
]

# Avoids duplicating the same row if the job is retried on the same day.
PREVENT_DUPLICATE_ROWS = True


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2. HELPERS
# ═══════════════════════════════════════════════════════
_adls_service_client = None
_fs_clients = {}


def get_adls_service_client():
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


def compute_md5_file(local_path: str) -> str:
    md5 = hashlib.md5()
    with open(local_path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            md5.update(chunk)
    return md5.hexdigest()


def normalize_date(value):
    if value is None:
        return None
    value_str = str(value).strip()
    return value_str or None


def build_logical_path(file_name: str) -> str:
    """
    Returns a logical path consistent with the rest of the pipeline:
      gold/exports/comprobantes/reporte_comprobantes_yyyy_mm_dd.xlsx
    """
    return f"{GOLD_FILESYSTEM}/{OUTPUT_DIR.strip('/')}/{file_name}"


def get_relative_path(logical_path: str) -> str:
    """
    Converts:
      gold/exports/comprobantes/file.xlsx
    into:
      exports/comprobantes/file.xlsx
    """
    parts = logical_path.split("/", 1)
    return parts[1] if len(parts) > 1 else ""


def adls_file_exists(logical_path: str) -> bool:
    relative_path = get_relative_path(logical_path)
    file_client = get_file_client(GOLD_FILESYSTEM, relative_path)
    try:
        file_client.get_file_properties()
        return True
    except ResourceNotFoundError:
        return False


def read_adls_to_bytes(logical_path: str) -> bytes:
    """Reads the Excel file from ADLS directly into memory."""
    relative_path = get_relative_path(logical_path)
    file_client = get_file_client(GOLD_FILESYSTEM, relative_path)
    return file_client.download_file().readall()


def upload_bytes_to_adls(data: bytes, logical_path: str):
    """Uploads bytes to ADLS directly without touching local disk."""
    relative_path = get_relative_path(logical_path)
    file_client = get_file_client(GOLD_FILESYSTEM, relative_path)
    file_client.upload_data(data, overwrite=True)


def as_excel_tuple(row: dict):
    return tuple(row.get(col) for col in EXCEL_COLUMNS)


def normalize_for_compare(value):
    if value is None:
        return ""
    if isinstance(value, float):
        return round(value, 2)
    return str(value).strip()


def existing_row_keys(ws):
    keys = set()
    if ws.max_row < 2:
        return keys

    for row_idx in range(2, ws.max_row + 1):
        values = []
        for col_idx in range(1, len(EXCEL_COLUMNS) + 1):
            values.append(normalize_for_compare(ws.cell(row=row_idx, column=col_idx).value))
        keys.add(tuple(values))
    return keys


def row_key(row: dict):
    return tuple(normalize_for_compare(row.get(col)) for col in EXCEL_COLUMNS)


def apply_excel_format(ws):
    header_fill = PatternFill(fill_type="solid", fgColor="FFFF00")
    header_font = Font(bold=True, color="000000")
    center = Alignment(horizontal="center", vertical="center")
    left = Alignment(horizontal="left", vertical="center")
    right = Alignment(horizontal="right", vertical="center")

    thin_side = Side(style="thin", color="000000")
    border = Border(left=thin_side, right=thin_side, top=thin_side, bottom=thin_side)

    # Headers
    for col_idx, col_name in enumerate(EXCEL_COLUMNS, start=1):
        cell = ws.cell(row=1, column=col_idx, value=col_name)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = center
        cell.border = border

    # Data formatting
    for row_idx in range(2, ws.max_row + 1):
        for col_idx, col_name in enumerate(EXCEL_COLUMNS, start=1):
            cell = ws.cell(row=row_idx, column=col_idx)
            cell.border = border

            if col_name == "MONTO":
                cell.number_format = '#,##0.00'
                cell.alignment = right
            elif col_name in ("DIAS PAGO",):
                cell.number_format = '0'
                cell.alignment = center
            elif col_name in ("ESTADO", "HES"):
                cell.alignment = center
            else:
                cell.alignment = left

    last_row = max(ws.max_row, 1)
    ws.auto_filter.ref = f"A1:{get_column_letter(len(EXCEL_COLUMNS))}{last_row}"
    ws.freeze_panes = "A2"
    ws.row_dimensions[1].height = 22

    widths = {
        "A": 30,  # CASE ID
        "B": 38,  # PROVEEDOR
        "C": 18,  # RUC
        "D": 18,  # TIPO COMPROB
        "E": 14,  # SERIE
        "F": 16,  # NUMERO
        "G": 16,  # EMISIÓN
        "H": 16,  # MONTO
        "I": 14,  # MONEDA
        "J": 20,  # OC
        "K": 22,  # GUIA REMISIÓN
        "L": 16,  # HES
        "M": 14,  # DIAS PAGO
        "N": 22,  # ESTADO
        "O": 36,  # EXPEDIENTE PDF
        "P": 36,  # XML FACTURA
    }

    for col_letter, width in widths.items():
        ws.column_dimensions[col_letter].width = width


def create_new_workbook_bytes() -> bytes:
    """Creates a new workbook in memory and returns its bytes."""
    wb = Workbook()
    ws = wb.active
    ws.title = "COMPROBANTES"
    for col_idx, col_name in enumerate(EXCEL_COLUMNS, start=1):
        ws.cell(row=1, column=col_idx, value=col_name)
    apply_excel_format(ws)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def append_rows_to_excel_bytes(excel_bytes: bytes, rows: list) -> tuple:
    """
    Opens the Excel file from in-memory bytes, appends new rows and returns (bytes, appended).
    Does not touch local disk.
    """
    wb = load_workbook(io.BytesIO(excel_bytes))
    ws = wb["COMPROBANTES"] if "COMPROBANTES" in wb.sheetnames else wb.active
    ws.title = "COMPROBANTES"

    for col_idx, col_name in enumerate(EXCEL_COLUMNS, start=1):
        ws.cell(row=1, column=col_idx, value=col_name)

    existing_keys = existing_row_keys(ws) if PREVENT_DUPLICATE_ROWS else set()
    appended = 0

    for row in rows:
        if PREVENT_DUPLICATE_ROWS and row_key(row) in existing_keys:
            print("[INFO] Row already exists in the daily Excel file. Not duplicated.")
            continue

        next_row = ws.max_row + 1
        for col_idx, col_name in enumerate(EXCEL_COLUMNS, start=1):
            ws.cell(row=next_row, column=col_idx, value=row.get(col_name))
        existing_keys.add(row_key(row))
        appended += 1

    apply_excel_format(ws)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue(), appended


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. INITIAL VALIDATIONS
# ═══════════════════════════════════════════════════════
step_start = datetime.now(timezone.utc)
pipeline_ok = True
exit_reason = None
exit_status = "success"

excel_report_path = None
excel_report_name = EXCEL_REPORT_NAME
excel_report_md5 = None
rows_selected = 0
rows_appended = 0
excel_bytes_in_memory = None
adls_file_previously_existed = False

log_control(
    CONTROL,
    stage="gold",
    sub_stage="export_excel_report",
    status="started",
    message_id=MESSAGE_ID,
    case_id=CASE_ID,
    thread_id=CONVERSATION_ID
)

upsert_case_state(
    CONTROL,
    case_id=CASE_ID,
    message_id=MESSAGE_ID,
    thread_id=CONVERSATION_ID,
    current_stage="gold_excel_export",
    current_status="running",
    is_reprocessable=True
)

if not CASE_ID:
    pipeline_ok = False
    exit_reason = "missing_case_id"
    exit_status = "failed"

    log_control(
        CONTROL,
        stage="gold",
        sub_stage="export_excel_report",
        status="failed",
        message_id=MESSAGE_ID,
        case_id=CASE_ID,
        thread_id=CONVERSATION_ID,
        error_message="Empty case_id. Cannot generate the Excel file.",
        error_type="validation",
        started_at=step_start
    )

    upsert_case_state(
        CONTROL,
        case_id=CASE_ID,
        message_id=MESSAGE_ID,
        thread_id=CONVERSATION_ID,
        current_stage="gold_excel_export",
        current_status="failed",
        error_code="missing_case_id",
        error_message="Empty case_id. Cannot generate the Excel file.",
        retry_count=1,
        is_reprocessable=True
    )

    raise ValueError("Empty case_id. Cannot generate the Excel file.")


# COMMAND ----------

report_rows = []

if pipeline_ok:
    print("[STEP 4] Querying approved case data in Gold...")

    df = (
        spark.table(GOLD_CASES_TABLE)
        .where(F.col("case_id") == F.lit(CASE_ID))
        .where(F.lower(F.col("final_status")) == F.lit("approved"))
        .select(
            F.col("case_id").alias("CASE ID"),
            F.col("supplier_name").alias("PROVEEDOR"),
            F.col("supplier_ruc").alias("RUC"),
            F.col("doc_tipo_comprob").alias("TIPO COMPROB"),
            F.col("doc_serie").alias("SERIE"),
            F.col("doc_numero").alias("NUMERO"),
            F.col("doc_issue_date").alias("EMISIÓN"),
            F.col("total_amount").cast("double").alias("MONTO"),
            F.col("currency").alias("MONEDA"),
            F.col("oc_number").alias("OC"),
            F.col("guia_number").alias("GUIA REMISIÓN"),
            F.col("hes_number").alias("HES"),
            F.col("payment_days").cast("int").alias("DIAS PAGO"),
            F.col("final_status").alias("ESTADO"),
            F.col("consolidated_pdf_name").alias("EXPEDIENTE PDF"),
            F.col("consolidated_xml_name").alias("XML FACTURA"),
            F.col("processed_at")
        )
        .orderBy(F.col("processed_at").desc_nulls_last())
        .limit(1)
        .drop("processed_at")
    )

    spark_rows = df.collect()
    rows_selected = len(spark_rows)

    for r in spark_rows:
        row_dict = r.asDict()
        row_dict["EMISIÓN"] = normalize_date(row_dict.get("EMISIÓN"))
        report_rows.append(row_dict)

    print(f"Approved rows found to append: {rows_selected}")

    if rows_selected == 0:
        exit_status = "skipped_no_approved_rows"
        exit_reason = "case_not_approved"
        print("[INFO] The case does not have final_status='approved'. The Excel file is neither generated nor updated.")


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. READ OR CREATE THE DAILY EXCEL FILE
# ═══════════════════════════════════════════════════════
if pipeline_ok and rows_selected > 0:
    print("[STEP 5] Preparing daily Excel file in memory...")

    excel_report_path     = build_logical_path(excel_report_name)
    excel_bytes_in_memory = None

    try:
        adls_file_previously_existed = adls_file_exists(excel_report_path)

        if adls_file_previously_existed:
            print(f"Existing daily file found: {excel_report_path}")
            excel_bytes_in_memory = read_adls_to_bytes(excel_report_path)
        else:
            print(f"No daily file exists. A new one will be created: {excel_report_path}")
            excel_bytes_in_memory = create_new_workbook_bytes()

    except Exception as e:
        pipeline_ok = False
        exit_reason = "excel_download_or_create_failed"
        exit_status = "failed"

        log_control(
            CONTROL,
            stage="gold",
            sub_stage="export_excel_report",
            status="failed",
            message_id=MESSAGE_ID,
            case_id=CASE_ID,
            thread_id=CONVERSATION_ID,
            error_message=str(e),
            error_type=classify_error(e),
            started_at=step_start
        )

        upsert_case_state(
            CONTROL,
            case_id=CASE_ID,
            message_id=MESSAGE_ID,
            thread_id=CONVERSATION_ID,
            current_stage="gold_excel_export",
            current_status="failed",
            error_code="excel_download_or_create_failed",
            error_message=str(e),
            retry_count=1,
            is_reprocessable=True
        )

        raise

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. APPEND NEW ROW TO THE DAILY EXCEL FILE AND SAVE TO GOLD
# ═══════════════════════════════════════════════════════
if pipeline_ok and rows_selected > 0:
    print("[STEP 6] Appending new row to the daily Excel file and saving to Gold...")

    try:
        excel_bytes_updated, rows_appended = append_rows_to_excel_bytes(excel_bytes_in_memory, report_rows)
        excel_report_md5 = hashlib.md5(excel_bytes_updated).hexdigest()

        upload_bytes_to_adls(excel_bytes_updated, excel_report_path)

        print(f"Daily Excel file updated: {excel_report_path}")
        print(f"Rows selected: {rows_selected}")
        print(f"Rows appended: {rows_appended}")
        print(f"MD5: {excel_report_md5}")

    except Exception as e:
        pipeline_ok = False
        exit_reason = "excel_append_or_upload_failed"
        exit_status = "failed"

        log_control(
            CONTROL,
            stage="gold",
            sub_stage="export_excel_report",
            status="failed",
            message_id=MESSAGE_ID,
            case_id=CASE_ID,
            thread_id=CONVERSATION_ID,
            error_message=str(e),
            error_type=classify_error(e),
            started_at=step_start
        )

        upsert_case_state(
            CONTROL,
            case_id=CASE_ID,
            message_id=MESSAGE_ID,
            thread_id=CONVERSATION_ID,
            current_stage="gold_excel_export",
            current_status="failed",
            error_code="excel_append_or_upload_failed",
            error_message=str(e),
            retry_count=1,
            is_reprocessable=True
        )

        raise



# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 7. FINAL LOG
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    log_status = "success" if rows_selected > 0 else "skipped"

    log_control(
        CONTROL,
        stage="gold",
        sub_stage="export_excel_report",
        status=log_status,
        message_id=MESSAGE_ID,
        case_id=CASE_ID,
        thread_id=CONVERSATION_ID,
        output_summary={
            "excel_report_path": excel_report_path,
            "excel_report_name": excel_report_name,
            "excel_report_md5": excel_report_md5,
            "run_date_utc": REPORT_DATE,
            "rows_selected": rows_selected,
            "rows_appended": rows_appended,
            "adls_file_previously_existed": adls_file_previously_existed,
            "final_status_filter": "approved",
            "columns": EXCEL_COLUMNS,
            "exit_reason": exit_reason,
        },
        started_at=step_start
    )

    upsert_case_state(
        CONTROL,
        case_id=CASE_ID,
        message_id=MESSAGE_ID,
        thread_id=CONVERSATION_ID,
        current_stage="gold_excel_export",
        current_status="success",
        last_successful_stage="gold_excel_export",
        is_reprocessable=True
    )

    if rows_selected > 0:
        print("Excel export completed successfully.")
        print(f"Daily file (UTC): {excel_report_path}")
        print(f"Rows appended: {rows_appended}")
    else:
        print("Excel export skipped: the case is not approved.")


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 9. TASK VALUES FOR THE NEXT STEP
# ═══════════════════════════════════════════════════════
dbutils.jobs.taskValues.set(key="case_id",                    value=CASE_ID or "")
dbutils.jobs.taskValues.set(key="message_id",                 value=MESSAGE_ID or "")
dbutils.jobs.taskValues.set(key="conversation_id",            value=CONVERSATION_ID or "")
dbutils.jobs.taskValues.set(key="remitente",                  value=REMITENTE or "")

dbutils.jobs.taskValues.set(key="excel_report_status",        value=exit_status or "success")
dbutils.jobs.taskValues.set(key="excel_report_path",          value=excel_report_path or "")
dbutils.jobs.taskValues.set(key="excel_report_name",          value=excel_report_name or "")
dbutils.jobs.taskValues.set(key="excel_report_md5",           value=excel_report_md5 or "")
dbutils.jobs.taskValues.set(key="excel_report_rows_selected", value=str(rows_selected or 0))
dbutils.jobs.taskValues.set(key="excel_report_rows_appended", value=str(rows_appended or 0))
dbutils.jobs.taskValues.set(key="excel_report_run_date_utc",  value=REPORT_DATE or "")

print("TaskValues set.")