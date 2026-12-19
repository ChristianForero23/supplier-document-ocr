# Databricks notebook source
# ═══════════════════════════════════════════════════════
# 0. PARAMETERS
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

# MAGIC %run /Shared/service_desk_agent_poc_V1.1/notifications/notify

# COMMAND ----------

# MAGIC %run /Shared/service_desk_agent_poc_V1.1/integrations/oracle_api

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 1. IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys, json, re
from datetime import datetime, timezone

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc_V1.1/bronze")
from helpers import log_control, merge_dataframe, upsert_case_state, enqueue_notification, classify_error

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, DoubleType, ArrayType
)

CATALOG = "supplier_desk"
SILVER  = f"{CATALOG}.silver"
GOLD    = f"{CATALOG}.gold"
CONTROL = f"{CATALOG}.control"
CONFIG  = f"{CATALOG}.config"

FABRIKAM_RUC = "20000000001"

# COMMAND ----------


# ═══════════════════════════════════════════════════════
# HELPER — Write to gold.cases_pending_review
# ═══════════════════════════════════════════════════════
def write_pending_review(case_type, case_type_number, supplier_ruc, supplier_name,
                         final_status, failed_validations, missing_documents, source_stage,
                         email_subject=None, email_sender=None):
    """Writes to gold.cases_pending_review — always, with or without case_type_number."""
    import uuid
    row = [{
        "review_id":          str(uuid.uuid4()),
        "case_id":            CASE_ID,
        "thread_id":          CONVERSATION_ID,
        "case_type":          case_type,
        "case_type_number":   case_type_number,
        "supplier_ruc":       supplier_ruc,
        "supplier_name":      supplier_name,
        "final_status":       final_status,
        "failed_validations": failed_validations or [],
        "missing_documents":  missing_documents or [],
        "source_stage":       source_stage,
        "review_status":      "pending",
        "assigned_to":        None,
        "resolution_notes":   None,
        "created_at":         datetime.now(timezone.utc),
        "updated_at":         datetime.now(timezone.utc),
    }]

    schema = StructType([
        StructField("review_id",          StringType(),            False),
        StructField("case_id",            StringType(),            False),
        StructField("thread_id",          StringType(),            True),
        StructField("case_type",          StringType(),            True),
        StructField("case_type_number",   StringType(),            True),
        StructField("supplier_ruc",       StringType(),            True),
        StructField("supplier_name",      StringType(),            True),
        StructField("final_status",       StringType(),            True),
        StructField("failed_validations", ArrayType(StringType()), True),
        StructField("missing_documents",  ArrayType(StringType()), True),
        StructField("source_stage",       StringType(),            True),
        StructField("review_status",      StringType(),            True),
        StructField("assigned_to",        StringType(),            True),
        StructField("resolution_notes",   StringType(),            True),
        StructField("created_at",         TimestampType(),         False),
        StructField("updated_at",         TimestampType(),         False),
    ])

    context_notes = []
    if email_subject:
        context_notes.append(f"Asunto: {email_subject}")
    if email_sender:
        context_notes.append(f"Remitente: {email_sender}")
    if context_notes:
        row[0]["failed_validations"] = (row[0]["failed_validations"] or []) + context_notes

    review_df = spark.createDataFrame(row, schema=schema)
    merge_dataframe(
        review_df, f"{GOLD}.cases_pending_review",
        "t.case_id = s.case_id AND t.source_stage = s.source_stage AND t.review_status = 'pending'"
    )

    print(f"  [REVIEW] ✓ Written — {case_type or 'unknown'} {case_type_number or 'no-number'} ({source_stage})")

# COMMAND ----------


# ═══════════════════════════════════════════════════════
# 2. STEP 0 — Validate that Silver extraction finished OK
# ═══════════════════════════════════════════════════════
step_start  = datetime.now(timezone.utc)
pipeline_ok = True
exit_reason = None
exit_status = "success"

print("\n[STEP 0] Validating Silver extraction status...")

extraction_status = spark.sql(f"""
    SELECT status
    FROM {CONTROL}.process_log
    WHERE case_id   = '{CASE_ID}'
      AND stage     = 'silver'
      AND sub_stage = 'extraction'
    ORDER BY inserted_at DESC
    LIMIT 1
""").first()

if not extraction_status:
    pipeline_ok = False
    exit_reason = "no_extraction_record"
    exit_status = "skipped"
    print("  ✗ No extraction record found")

elif extraction_status["status"] == "failed":
    pipeline_ok = False
    exit_reason = "extraction_failed"
    exit_status = "skipped"
    print("  ✗ Extraction failed — already notified by Silver Extract")

elif extraction_status["status"] != "success":
    pipeline_ok = False
    exit_reason = f"extraction_{extraction_status['status']}"
    exit_status = "skipped"
    print(f"  → Extraction status = '{extraction_status['status']}' — already handled")

if pipeline_ok:
    print("  ✓ Extraction OK")
    log_control(
        CONTROL, stage="silver", sub_stage="consolidation", status="started",
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID
    )
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_consolidation", current_status="running", is_reprocessable=True
    )


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. STEP 1 — Read extracted documents
# ═══════════════════════════════════════════════════════
docs = []

if pipeline_ok:
    print("\n[STEP 1] Loading extracted documents...")

    docs = spark.sql(f"""
        SELECT *
        FROM {SILVER}.documents_extracted
        WHERE case_id          = '{CASE_ID}'
          AND extraction_status = 'extracted'
    """).collect()

    if not docs:
        pipeline_ok = False
        exit_reason = "no_extracted_documents"
        exit_status = "failed"
        log_control(
            CONTROL, stage="silver", sub_stage="consolidation", status="failed",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message="No extracted documents",
            error_type="business",
            started_at=step_start
        )
        print("  ✗ No extracted documents — recorded for manual review")
    else:
        print(f"  → {len(docs)} documents loaded")


# COMMAND ----------

# ── Group by doc_class ──
by_class = {}

if pipeline_ok:
    for d in docs:
        cls = d["doc_class"] or "unknown"
        if cls == "cdr":
            print(f"  → CDR skipped: {d['doc_number']}")
            continue
        by_class.setdefault(cls, []).append(d)

    for cls, items in by_class.items():
        print(f"  - {cls}: {len(items)}")

# ═══════════════════════════════════════════════════════
# 4. STEP 2 — Determine case_type
# ═══════════════════════════════════════════════════════
case_type    = None
is_oc_exempt = False

def load_oc_exempt_suppliers() -> set:
    """Loads exempt suppliers from the config table; keeps the PoC fallback if the table does not exist or is empty."""
    fallback = {
        "20000000015", "20000000002", "20000000003", "20000000004",
        "20000000005", "20000000006", "20000000007", "20000000008",
        "20000000009", "20000000010", "20000000011", "10000000001",
        "10000000002", "20000000012", "20000000013", "20000000014",
    }
    try:
        rows = spark.sql(f"""
            SELECT supplier_ruc
            FROM {CONFIG}.oc_exempt_suppliers
            WHERE is_active = true
              AND (valid_from IS NULL OR valid_from <= current_date())
              AND (valid_to IS NULL OR valid_to >= current_date())
        """).collect()
        values = {r["supplier_ruc"] for r in rows if r["supplier_ruc"]}
        return values or fallback
    except Exception as e:
        log_control(
            CONTROL, stage="silver", sub_stage="config", status="warning",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message=f"Could not read config.oc_exempt_suppliers: {e}",
            error_type=classify_error(e)
        )
        return fallback

OC_EXEMPT_SUPPLIERS = load_oc_exempt_suppliers()

if pipeline_ok:
    print("\n[STEP 2] Determining case type...")

    invoices     = by_class.get("invoice", [])
    credit_notes = by_class.get("credit_note", [])
    ocs          = by_class.get("purchase_order", [])
    oss          = by_class.get("service_order", [])
    guias        = by_class.get("despatch_note", [])
    hess         = by_class.get("hes", [])

    # Detect the supplier RUC to check whether it is exempt
    supplier_ruc_tmp = next(
        (d["supplier_ruc"] for d in invoices if d["supplier_ruc"]), None
    )
    is_oc_exempt = supplier_ruc_tmp in OC_EXEMPT_SUPPLIERS

    if is_oc_exempt and invoices:
        case_type = "EX"
    elif credit_notes and not ocs and not oss:
        case_type = "NC"
    elif ocs:
        case_type = "OC"
    elif oss or hess:
        case_type = "OS"
    elif invoices:
        # Fallback — invoice only, look for references in the XML
        has_hes_ref = any(i["referenced_hes"] for i in invoices)
        has_oc_ref  = any(i["referenced_oc"]  for i in invoices)
        if has_hes_ref:
            case_type = "OS"
        elif has_oc_ref:
            case_type = "OC"
        else:
            case_type = "unknown"
    else:
        case_type = "unknown"

    print(f"  → case_type:    {case_type}")
    print(f"  → is_oc_exempt: {is_oc_exempt}")


# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 2.5 — Query Oracle for PO/SO
# ═══════════════════════════════════════════════════════
oracle_flag_domiciliado = None
oracle_tax_registration = None
oracle_currency         = None
oracle_document_status  = None
oracle_queried_at       = None
oracle_receipt_numbers  = []
oracle_bills_of_lading  = []
is_domiciliado          = True

if pipeline_ok and case_type in ("OC", "OS"):
    oc_numbers_in_pdfs_tmp = list({o["doc_number"] for o in by_class.get("purchase_order", []) if o["doc_number"]})
    os_numbers_in_pdfs_tmp = list({o["doc_number"] for o in by_class.get("service_order",  []) if o["doc_number"]})

    query_number = oc_numbers_in_pdfs_tmp[0] if case_type == "OC" and oc_numbers_in_pdfs_tmp else \
                   os_numbers_in_pdfs_tmp[0] if case_type == "OS" and os_numbers_in_pdfs_tmp else None

    if query_number:
        print(f"\n[STEP 2.5] Querying Oracle — {case_type}: {query_number}...")
        oracle_queried_at = datetime.now(timezone.utc)

        oracle_result = get_po_details_safe(po_number=query_number)

        if not oracle_result.get("ok"):
            pipeline_ok = False
            exit_reason = "oracle_unavailable" if oracle_result.get("is_retryable") else "oracle_query_failed"
            exit_status = "failed"
            log_control(
                CONTROL, stage="silver", sub_stage="consolidation", status="failed",
                message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
                error_message=f"Oracle query failed: {oracle_result.get('error_message')}",
                error_type=oracle_result.get("error_type") or "transient_error",
                started_at=step_start
            )
            print(f"  ✗ Oracle unavailable/error — case sent to review, supplier not notified")
        else:
            po_data = oracle_result.get("data") or {}
            output  = po_data.get("output", [])

            if output:
                oracle_flag_domiciliado = output[0].get("flagDomiciliado")
                oracle_tax_registration = output[0].get("taxRegistration", "").strip()
                oracle_currency         = output[0].get("currency")
                oracle_document_status  = output[0].get("documentStatus")
                is_domiciliado          = oracle_flag_domiciliado == "Y"

                oracle_receipt_numbers = list({
                    str(line.get("receiptNumber", "")).strip()
                    for line in output
                    if str(line.get("receiptNumber", "")).strip()
                })
                oracle_bills_of_lading = list({
                    str(line.get("Bill of Lading", "")).strip()
                    for line in output
                    if str(line.get("Bill of Lading", "")).strip()
                })

                print(f"  → flagDomiciliado:   {oracle_flag_domiciliado}")
                print(f"  → taxRegistration:   {oracle_tax_registration}")
                print(f"  → documentStatus:    {oracle_document_status}")
                print(f"  → is_domiciliado:    {is_domiciliado}")
                print(f"  → receiptNumbers:    {oracle_receipt_numbers[:5]}{'...' if len(oracle_receipt_numbers) > 5 else ''}")
                print(f"  → bills_of_lading:   {oracle_bills_of_lading[:5]}{'...' if len(oracle_bills_of_lading) > 5 else ''}")
            else:
                pipeline_ok = False
                exit_reason = "oc_not_found_in_oracle"
                exit_status = "failed"
                log_control(
                    CONTROL, stage="silver", sub_stage="consolidation", status="failed",
                    message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
                    error_message=f"{case_type} {query_number} not found in Oracle",
                    error_type="business_error",
                    started_at=step_start
                )
                enqueue_notification(
                    GOLD, case_id=CASE_ID, thread_id=CONVERSATION_ID,
                    original_message_id=MESSAGE_ID, supplier_ruc=supplier_ruc_tmp,
                    template="oc_not_found",
                    payload={
                        "oc_number": query_number if case_type == "OC" else None,
                        "os_number": query_number if case_type == "OS" else None,
                    }
                )
                print(f"  ✗ {case_type} {query_number} not found in Oracle — notification queued")
    else:
        print(f"\n[STEP 2.5] Skipped — no PDF number available for Oracle query")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. STEP 3 — Consolidate case information
# ═══════════════════════════════════════════════════════
# Silver only consolidates data — it does NOT apply business validations
# Validations are applied in Gold

invoice_count       = 0
credit_note_count   = 0
has_oc_pdf          = False
has_os_pdf          = False
has_guia_pdf        = False
has_hes_pdf         = False
invoice_numbers     = []
credit_note_numbers = []
oc_number_from_pdf  = None
os_number_from_pdf  = None
nc_number_from_pdf  = None
oc_numbers_mentioned   = []
os_numbers_mentioned   = []
guia_numbers_mentioned = []
hes_numbers_mentioned  = []
supplier_ruc        = None
supplier_name       = None
currency            = None
total_sum           = 0
payment_days        = None
doc_serie           = None
doc_numero          = None
doc_tipo_comprob    = None
doc_issue_date      = None
customers           = set()
sig_daniel_oc     = None
sig_carlos_oc  = None
sig_daniel_os     = None
sig_carlos_os  = None

if pipeline_ok:
    print("\n[STEP 3] Consolidating case data...")

    invoice_count     = len(invoices)
    credit_note_count = len(credit_notes)
    has_oc_pdf        = len(ocs)   > 0
    has_os_pdf        = len(oss)   > 0
    has_guia_pdf      = len(guias) > 0
    has_hes_pdf       = len(hess)  > 0

    invoice_numbers     = [i["doc_number"] for i in invoices     if i["doc_number"]]
    credit_note_numbers = [c["doc_number"] for c in credit_notes if c["doc_number"]]

    # ── Most recent document per doc_class ──
    def most_recent(docs_list: list, filter_fn=None):
        candidates = [d for d in docs_list if filter_fn(d)] if filter_fn else docs_list
        if not candidates:
            return None
        return sorted(candidates, key=lambda x: x["extracted_at"], reverse=True)[0]

    oc_doc = most_recent(by_class.get("purchase_order", []), lambda d: d["doc_number"])
    os_doc = most_recent(by_class.get("service_order",  []), lambda d: d["doc_number"])
    nc_doc = most_recent(by_class.get("credit_note",    []),
                         lambda d: d["doc_number"] and d["extraction_source"] != "xml_parser")

    oc_number_from_pdf = oc_doc["doc_number"] if oc_doc else None
    os_number_from_pdf = os_doc["doc_number"] if os_doc else None
    nc_number_from_pdf = nc_doc["doc_number"] if nc_doc else None

    print(f"  → oc_number_from_pdf: {oc_number_from_pdf}")
    print(f"  → os_number_from_pdf: {os_number_from_pdf}")
    print(f"  → nc_number_from_pdf: {nc_number_from_pdf}")

    # ── Case data — prefer the most recent XML ──
    main_docs = invoices if invoices else credit_notes
    xml_docs  = [d for d in main_docs if d["extraction_source"] == "xml_parser"]
    ref_docs  = xml_docs if xml_docs else main_docs
    ref_docs  = sorted(ref_docs, key=lambda x: x["extracted_at"], reverse=True)

    if ref_docs:
        suppliers  = {d["supplier_ruc"]  for d in ref_docs if d["supplier_ruc"]}
        customers  = {d["customer_ruc"]  for d in ref_docs if d["customer_ruc"]}
        currencies = {d["currency"]      for d in ref_docs if d["currency"]}

        supplier_ruc  = list(suppliers)[0]  if len(suppliers)  == 1 else None
        supplier_name = ref_docs[0]["supplier_name"]
        currency      = list(currencies)[0] if len(currencies) == 1 else None
        total_sum     = sum(d["total_amount"] or 0 for d in ref_docs)

        first_doc        = ref_docs[0]
        doc_serie        = first_doc["doc_series"]
        doc_numero       = first_doc["doc_number"].split("-")[1] if first_doc["doc_number"] and "-" in first_doc["doc_number"] else first_doc["doc_number"]
        doc_tipo_comprob = first_doc["doc_type_code"]
        doc_issue_date   = first_doc["issue_date"]

    # ── payment_days — from the most recent PO or SO document ──
    if case_type == "OC" and oc_doc:
        payment_days = oc_doc["payment_days"]
        if payment_days:
            print(f"  → payment_days from OC PDF: {payment_days}")
    elif case_type == "OS" and os_doc:
        payment_days = os_doc["payment_days"]
        if payment_days:
            print(f"  → payment_days from OS PDF: {payment_days}")

    # ── References from the XML ──
    xml_docs_sorted = sorted(xml_docs, key=lambda x: x["extracted_at"], reverse=True)
    oc_numbers_mentioned   = list({d["referenced_oc"]   for d in xml_docs_sorted if d["referenced_oc"]})
    guia_numbers_mentioned = list({d["referenced_guia"] for d in xml_docs_sorted if d["referenced_guia"]})
    hes_numbers_mentioned  = list({d["referenced_hes"]  for d in xml_docs_sorted if d["referenced_hes"]})

    # ── Enrich with doc_number from attached PDFs ──
    # If the XML has no referenced_guia, take the number from the attached despatch note PDF
    guia_numbers_from_pdfs = [d["doc_number"] for d in guias if d["doc_number"]]
    guia_numbers_mentioned = list({*guia_numbers_mentioned, *guia_numbers_from_pdfs})

    # If the XML has no referenced_oc, take the number from the attached PO PDF
    if oc_number_from_pdf and oc_number_from_pdf not in oc_numbers_mentioned:
        oc_numbers_mentioned = list({*oc_numbers_mentioned, oc_number_from_pdf})

    # If the XML has no referenced_hes, take the number from the attached HES PDF
    hes_numbers_from_pdfs = [d["doc_number"] for d in hess if d["doc_number"]]
    hes_numbers_mentioned = list({*hes_numbers_mentioned, *hes_numbers_from_pdfs})

    os_docs_extracted    = sorted(
        [d for d in by_class.get("service_order", []) if d["doc_number"]],
        key=lambda x: x["extracted_at"], reverse=True
    )
    os_numbers_mentioned = list({d["doc_number"] for d in os_docs_extracted})

    # ── Signatures — from the most recent PO/SO document ──
    if oc_doc:
        sig_daniel_oc    = oc_doc["signature_daniel_ortiz"]
        sig_carlos_oc = oc_doc["signature_carlos_rojas"]
    if os_doc:
        sig_daniel_os    = os_doc["signature_daniel_ortiz"]
        sig_carlos_os = os_doc["signature_carlos_rojas"]

    print(f"  → supplier_ruc:           {supplier_ruc}")
    print(f"  → currency:               {currency}")
    print(f"  → customers:              {customers}")
    print(f"  → oc_numbers_mentioned:   {oc_numbers_mentioned}")
    print(f"  → guia_numbers_mentioned: {guia_numbers_mentioned}")
    print(f"  → hes_numbers_mentioned:  {hes_numbers_mentioned}")
    print(f"  → sig_daniel_oc:        {sig_daniel_oc}")
    print(f"  → sig_carlos_oc:     {sig_carlos_oc}")
    print(f"  → sig_daniel_os:        {sig_daniel_os}")
    print(f"  → sig_carlos_os:     {sig_carlos_os}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. STEP 4 — Write silver.cases_consolidated
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print("\n[STEP 4] Writing silver.cases_consolidated...")

    # Serialize customers as a list for storage
    customers_list = list(customers) if customers else []

    consolidated_row = [{
        "case_id":                CASE_ID,
        "thread_id":              CONVERSATION_ID,
        "case_type":              case_type,
        "invoice_count":          invoice_count,
        "credit_note_count":      credit_note_count,
        "has_oc_pdf":             has_oc_pdf,
        "has_os_pdf":             has_os_pdf,
        "has_guia_pdf":           has_guia_pdf,
        "has_hes_pdf":            has_hes_pdf,
        "invoice_numbers":        invoice_numbers,
        "credit_note_numbers":    credit_note_numbers,
        "supplier_ruc":           supplier_ruc,
        "supplier_name":          supplier_name,
        "currency":               currency,
        "customers":              customers_list,
        "total_amount_sum":       float(total_sum),
        "payment_days":           payment_days,
        "doc_serie":              doc_serie,
        "doc_numero":             doc_numero,
        "doc_tipo_comprob":       doc_tipo_comprob,
        "doc_issue_date":         doc_issue_date,
        "oc_number_from_pdf":     oc_number_from_pdf,
        "os_number_from_pdf":     os_number_from_pdf,
        "nc_number_from_pdf":     nc_number_from_pdf,
        "is_oc_exempt":           is_oc_exempt,
        "oc_numbers_mentioned":   oc_numbers_mentioned,
        "os_numbers_mentioned":   os_numbers_mentioned,
        "guia_numbers_mentioned": guia_numbers_mentioned,
        "hes_numbers_mentioned":  hes_numbers_mentioned,
        "sig_daniel_oc":        sig_daniel_oc,
        "sig_carlos_oc":     sig_carlos_oc,
        "sig_daniel_os":        sig_daniel_os,
        "sig_carlos_os":     sig_carlos_os,
        "oracle_flag_domiciliado": oracle_flag_domiciliado,
        "oracle_tax_registration": oracle_tax_registration,
        "oracle_currency":         oracle_currency,
        "oracle_document_status":  oracle_document_status,
        "oracle_receipt_numbers":  oracle_receipt_numbers,
        "oracle_bills_of_lading":  oracle_bills_of_lading,
        "oracle_queried_at":       oracle_queried_at,
        "consolidated_at":         datetime.now(timezone.utc),
    }]

    schema = StructType([
        StructField("case_id",                StringType(),            False),
        StructField("thread_id",              StringType(),            True),
        StructField("case_type",              StringType(),            True),
        StructField("invoice_count",          IntegerType(),           True),
        StructField("credit_note_count",      IntegerType(),           True),
        StructField("has_oc_pdf",             BooleanType(),           True),
        StructField("has_os_pdf",             BooleanType(),           True),
        StructField("has_guia_pdf",           BooleanType(),           True),
        StructField("has_hes_pdf",            BooleanType(),           True),
        StructField("invoice_numbers",        ArrayType(StringType()), True),
        StructField("credit_note_numbers",    ArrayType(StringType()), True),
        StructField("supplier_ruc",           StringType(),            True),
        StructField("supplier_name",          StringType(),            True),
        StructField("currency",               StringType(),            True),
        StructField("customers",              ArrayType(StringType()), True),
        StructField("total_amount_sum",       DoubleType(),            True),
        StructField("payment_days",           IntegerType(),           True),
        StructField("doc_serie",              StringType(),            True),
        StructField("doc_numero",             StringType(),            True),
        StructField("doc_tipo_comprob",       StringType(),            True),
        StructField("doc_issue_date",         StringType(),            True),
        StructField("oc_number_from_pdf",     StringType(),            True),
        StructField("os_number_from_pdf",     StringType(),            True),
        StructField("nc_number_from_pdf",     StringType(),            True),
        StructField("is_oc_exempt",           BooleanType(),           True),
        StructField("oc_numbers_mentioned",   ArrayType(StringType()), True),
        StructField("os_numbers_mentioned",   ArrayType(StringType()), True),
        StructField("guia_numbers_mentioned", ArrayType(StringType()), True),
        StructField("hes_numbers_mentioned",  ArrayType(StringType()), True),
        StructField("sig_daniel_oc",        BooleanType(),           True),
        StructField("sig_carlos_oc",     BooleanType(),           True),
        StructField("sig_daniel_os",        BooleanType(),           True),
        StructField("sig_carlos_os",     BooleanType(),           True),
        StructField("oracle_flag_domiciliado", StringType(),           True),
        StructField("oracle_tax_registration", StringType(),           True),
        StructField("oracle_currency",         StringType(),           True),
        StructField("oracle_document_status",  StringType(),           True),
        StructField("oracle_receipt_numbers",  ArrayType(StringType()), True),
        StructField("oracle_bills_of_lading",  ArrayType(StringType()), True),
        StructField("oracle_queried_at",       TimestampType(),        True),
        StructField("consolidated_at",         TimestampType(),        False),
    ])

    consolidated_df = spark.createDataFrame(consolidated_row, schema=schema)
    merge_dataframe(consolidated_df, f"{SILVER}.cases_consolidated", "t.case_id = s.case_id")

    print("  ✓ Written/upsert")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# RESCUE — If it failed, try to write to pending_review
# ═══════════════════════════════════════════════════════
if not pipeline_ok:
    print("\n[PENDING_REVIEW] Recording in dashboard...")
    try:
        email_ctx = spark.sql(f"""
            SELECT subject, sender
            FROM {CATALOG}.bronze.emails_raw
            WHERE case_id = '{CASE_ID}' AND message_id = '{MESSAGE_ID}'
            LIMIT 1
        """).first()
        subj   = email_ctx["subject"] if email_ctx else None
        sender = email_ctx["sender"]  if email_ctx else REMITENTE

        known_docs = []
        try:
            known_docs = spark.sql(f"""
                SELECT doc_class, doc_number, referenced_oc,
                       supplier_ruc, supplier_name
                FROM {SILVER}.documents_extracted
                WHERE case_id = '{CASE_ID}' AND extraction_status = 'extracted'
            """).collect()
        except Exception as e:
            log_control(
                CONTROL, stage="silver", sub_stage="pending_review_context", status="warning",
                message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
                error_message=str(e), error_type=classify_error(e)
            )

        oc_known  = next((d["referenced_oc"] for d in known_docs if d["referenced_oc"]), None)
        nc_known  = next((d["doc_number"]     for d in known_docs
                          if d["doc_class"] == "credit_note" and d["doc_number"]), None)
        sup_ruc   = next((d["supplier_ruc"]   for d in known_docs if d["supplier_ruc"]),
                         supplier_ruc)
        sup_name  = next((d["supplier_name"]  for d in known_docs if d["supplier_name"]),
                         None)

        case_type_known   = case_type or ("OC" if oc_known else ("NC" if nc_known else None))
        case_number_known = (oc_number_from_pdf or os_number_from_pdf or
                             nc_number_from_pdf or oc_known or nc_known)

        write_pending_review(
            case_type=case_type_known,
            case_type_number=case_number_known,
            supplier_ruc=sup_ruc,
            supplier_name=sup_name,
            final_status=exit_reason or "consolidation_failed",
            failed_validations=[exit_reason] if exit_reason else [],
            missing_documents=[],
            source_stage="silver_consolidation",
            email_subject=subj,
            email_sender=sender,
        )
    except Exception as ex:
        print(f"  [PENDING_REVIEW] Error: {ex}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 7. STEP 5 — Closing log
# ═══════════════════════════════════════════════════════
end_time = datetime.now(timezone.utc)

if pipeline_ok:
    silver_status  = "success"
    silver_outcome = "ready_for_gold"

    log_control(
        CONTROL, stage="silver", sub_stage="consolidation", status=silver_status,
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
        output_summary={
            "case_type":        case_type,
            "invoice_count":    invoice_count,
            "credit_note_count": credit_note_count,
            "outcome":          silver_outcome,
        },
        started_at=step_start,
        ended_at=end_time
    )
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_consolidation", current_status="success",
        last_successful_stage="silver_consolidation", is_reprocessable=True
    )
else:
    silver_status  = exit_status
    silver_outcome = exit_reason

print(f"\n{'='*60}")
print(f"SILVER CONSOLIDATION COMPLETED")
print(f"  case_id:     {CASE_ID}")
print(f"  case_type:   {case_type}")
print(f"  status:      {silver_status}")
print(f"  outcome:     {silver_outcome}")
if not pipeline_ok:
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_consolidation", current_status=exit_status,
        error_code=exit_reason, is_reprocessable=True, retry_count=1
    )
    print(f"  exit_reason: {exit_reason}")
print(f"  duration:    {(end_time - step_start).total_seconds():.1f}s")
print(f"{'='*60}")