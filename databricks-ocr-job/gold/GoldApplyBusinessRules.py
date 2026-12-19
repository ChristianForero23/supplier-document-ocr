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

# MAGIC %run /Shared/service_desk_agent_poc/notifications/notify

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 1. IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys, json, uuid, re
from datetime import datetime, timezone

sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc/bronze")
from helpers import log_control

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, DoubleType, ArrayType
)

CATALOG = "supplier_desk"
SILVER  = f"{CATALOG}.silver"
GOLD    = f"{CATALOG}.gold"
CONTROL = f"{CATALOG}.control"

FABRIKAM_RUC = "20000000001"

# COMMAND ----------

#═══════════════════════════════════════════════════════
# NORMALIZATION HELPERS
# ═══════════════════════════════════════════════════════
def normalize_doc_number(num: str) -> str:
    if not num:
        return None
    cleaned = num.upper().strip()
    for prefix in ["ORD", "OC", "OS"]:
        if cleaned.startswith(prefix):
            cleaned = cleaned[len(prefix):]
            break
    if cleaned.isdigit():
        return cleaned.lstrip("0") or "0"
    return cleaned

def normalize_hes(num: str) -> str:
    if not num:
        return None
    cleaned = str(num).upper().strip()
    for prefix in ["HES-", "HES "]:
        if cleaned.startswith(prefix):
            cleaned = cleaned[len(prefix):].strip()
            break
    if cleaned.upper().startswith("HES"):
        cleaned = cleaned[3:].strip()
    return cleaned.lstrip("0") or "0"

def normalize_bol(num: str) -> str:
    if not num:
        return None
    # Remove spaces, hyphens and the "09-" route prefix
    cleaned = str(num).upper().strip().replace(" ", "").replace("-", "")
    if cleaned.startswith("09"):
        cleaned = cleaned[2:]
    return cleaned

def bol_matches(guia: str, bol: str) -> bool:
    """Compares two despatch note/BoL numbers, tolerating zero padding and prefixes."""
    if not guia or not bol:
        return False
    g = normalize_bol(guia)
    b = normalize_bol(bol)

    # 1. Exact comparison
    if g == b:
        return True
    # 2. Contains in both directions
    if g in b or b in g:
        return True
    # 3. Zero tolerance — compare alphanumeric parts without leading zeros
    g_parts = re.findall(r'[A-Z]+|\d+', g)
    b_parts = re.findall(r'[A-Z]+|\d+', b)
    if len(g_parts) == len(b_parts):
        if all(
            gp == bp or gp.lstrip("0") == bp.lstrip("0")
            for gp, bp in zip(g_parts, b_parts)
        ):
            return True
    # 4. Compare digits only, without leading zeros (fallback)
    g_digits = "".join(filter(str.isdigit, g)).lstrip("0")
    b_digits = "".join(filter(str.isdigit, b)).lstrip("0")
    if g_digits and b_digits and len(g_digits) >= 5 and (
        g_digits in b_digits or b_digits in g_digits
    ):
        return True
    return False

# COMMAND ----------

#═══════════════════════════════════════════════════════
# HELPER — Write to gold.cases_pending_review
# ═══════════════════════════════════════════════════════
def write_pending_review(case_type, case_type_number, supplier_ruc, supplier_name,
                         final_status, failed_validations, missing_documents, source_stage,
                         email_subject=None, email_sender=None):
    """Writes to gold.cases_pending_review — always, with or without case_type_number."""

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

    spark.createDataFrame(row, schema=schema) \
         .write.mode("append") \
         .saveAsTable(f"{GOLD}.cases_pending_review")

    print(f"  [REVIEW] ✓ Written — {case_type or 'unknown'} {case_type_number or 'no-number'} ({source_stage})")

# COMMAND ----------

#═══════════════════════════════════════════════════════
# 2. STEP 0 — Validate that Silver consolidation finished OK
# ═══════════════════════════════════════════════════════
# ── Consolidated document paths from BronzeCreateConsolidated ──
consolidated_pdf_path = dbutils.jobs.taskValues.get(taskKey="BronzeCreateConsolidated", key="consolidated_pdf_path", default="") or None
consolidated_pdf_name = dbutils.jobs.taskValues.get(taskKey="BronzeCreateConsolidated", key="consolidated_pdf_name", default="") or None
consolidated_xml_path = dbutils.jobs.taskValues.get(taskKey="BronzeCreateConsolidated", key="consolidated_xml_path", default="") or None
consolidated_xml_name = dbutils.jobs.taskValues.get(taskKey="BronzeCreateConsolidated", key="consolidated_xml_name", default="") or None

step_start  = datetime.now(timezone.utc)
pipeline_ok = True
exit_reason = None
exit_status = "success"

print("\n[STEP 0] Validating Silver consolidation status...")

silver_status_rec = spark.sql(f"""
    SELECT status
    FROM {CONTROL}.process_log
    WHERE case_id   = '{CASE_ID}'
      AND stage     = 'silver'
      AND sub_stage = 'consolidation'
    ORDER BY inserted_at DESC
    LIMIT 1
""").first()

if not silver_status_rec:
    pipeline_ok = False
    exit_reason = "no_silver_record"
    exit_status = "skipped"
    print("  ✗ No Silver consolidation record found")

elif silver_status_rec["status"] == "failed":
    pipeline_ok = False
    exit_reason = "silver_failed"
    exit_status = "skipped"
    print("  ✗ Silver failed — recorded for manual review")

elif silver_status_rec["status"] != "success":
    pipeline_ok = False
    exit_reason = f"silver_{silver_status_rec['status']}"
    exit_status = "skipped"
    print(f"  → Silver status = '{silver_status_rec['status']}' — already handled")

if pipeline_ok:
    print(f"  ✓ Silver OK")
    log_control(
        CONTROL, stage="gold", sub_stage="business_rules", status="started",
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID
    )

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. STEP 1 — Read consolidated case and resolve numbers
# ═══════════════════════════════════════════════════════
case         = None
case_type    = None
supplier_ruc = None

if pipeline_ok:
    print("\n[STEP 1] Loading consolidated case...")

    case = spark.sql(f"""
        SELECT *
        FROM {SILVER}.cases_consolidated
        WHERE case_id = '{CASE_ID}'
        ORDER BY consolidated_at DESC
        LIMIT 1
    """).first()

    if not case:
        pipeline_ok = False
        exit_reason = "no_consolidated_case"
        exit_status = "failed"
        log_control(
            CONTROL, stage="gold", sub_stage="business_rules", status="failed",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message="No consolidated case",
            error_type="data",
            started_at=step_start
        )
        print("  ✗ No consolidated case — recorded for manual review")
    else:
        case_type    = case["case_type"]
        supplier_ruc = case["supplier_ruc"]
        is_oc_exempt = case["is_oc_exempt"] or False

        oc_number          = case["oc_number_from_pdf"]        if case["oc_number_from_pdf"]        else None
        os_number          = case["os_number_from_pdf"]        if case["os_number_from_pdf"]        else None
        guia_number        = case["guia_numbers_mentioned"][0] if case["guia_numbers_mentioned"]    else None
        hes_number         = case["hes_numbers_mentioned"][0]  if case["hes_numbers_mentioned"]     else None
        credit_note_number = case["nc_number_from_pdf"]        if case["nc_number_from_pdf"]        else None

        # case_type_number — main identifier of the case
        if case_type == "OC":
            case_type_number = oc_number
        elif case_type == "OS":
            case_type_number = os_number
        elif case_type == "NC":
            case_type_number = credit_note_number
        elif case_type == "EX":
            # For EX the key is the invoice series-number
            case_type_number = f"{case['doc_serie']}-{case['doc_numero']}" \
                               if case["doc_serie"] and case["doc_numero"] else None
        else:
            case_type_number = None

        oracle_tax_registration = case["oracle_tax_registration"] or ""
        oracle_flag_domiciliado = case["oracle_flag_domiciliado"]
        is_domiciliado          = oracle_flag_domiciliado == "Y" if oracle_flag_domiciliado else True
        oracle_receipt_numbers  = list(case["oracle_receipt_numbers"] or [])
        oracle_bills_of_lading  = list(case["oracle_bills_of_lading"] or [])

        print(f"  → case_type:             {case_type}")
        print(f"  → case_type_number:      {case_type_number}")
        print(f"  → supplier_ruc:          {supplier_ruc}")
        print(f"  → is_oc_exempt:          {is_oc_exempt}")
        print(f"  → is_domiciliado:        {is_domiciliado}")

# COMMAND ----------

#═══════════════════════════════════════════════════════
# STEP 1.5 — RN-10: Validate RUC against Oracle
# ═══════════════════════════════════════════════════════
rn_oracle_oc_valid = True

if pipeline_ok and case_type in ("OC", "OS") and case_type_number and not is_domiciliado:
    print(f"\n[STEP 1.5] NON-domiciled supplier — RUC validation skipped")

if pipeline_ok and case_type in ("OC", "OS") and case_type_number and is_domiciliado:
    print(f"\n[STEP 1.5] Validating RUC against Oracle...")

    if not oracle_tax_registration:
        rn_oracle_oc_valid = False
        pipeline_ok        = False
        exit_reason        = "oc_not_found_in_oracle"
        exit_status        = "failed"
        log_control(
            CONTROL, stage="gold", sub_stage="business_rules", status="failed",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message=f"{case_type} {case_type_number} not found in Oracle",
            error_type="validation",
            started_at=step_start
        )
        notify_provider(
            case_id=CASE_ID,
            original_message_id=MESSAGE_ID,
            remitente=REMITENTE,
            template="oc_not_found",
            payload={},
        )
        print(f"  ✗ Oracle data not available — supplier notified")
    else:
        rucs_match = oracle_tax_registration == (supplier_ruc or "")
        print(f"  → Oracle RUC: {oracle_tax_registration}")
        print(f"  → Silver RUC: {supplier_ruc}")
        print(f"  → Match:      {rucs_match}")

        if not rucs_match:
            rn_oracle_oc_valid = False
            pipeline_ok        = False
            exit_reason        = "oc_ruc_mismatch"
            exit_status        = "failed"
            log_control(
                CONTROL, stage="gold", sub_stage="business_rules", status="failed",
                message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
                error_message=f"RUC mismatch — Oracle: {oracle_tax_registration}, invoice: {supplier_ruc}",
                error_type="validation",
                started_at=step_start
            )
            notify_provider(
                case_id=CASE_ID,
                original_message_id=MESSAGE_ID,
                remitente=REMITENTE,
                template="validation_failed",
                payload={"failed_validations": [f"oc_ruc_mismatch: oracle={oracle_tax_registration} factura={supplier_ruc}"]},
            )
            print(f"  ✗ RUC mismatch — supplier notified")
        else:
            print(f"  ✓ RUC matches Oracle")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 2 — Rule 2: Idempotency
# ═══════════════════════════════════════════════════════
duplicate_of_case_id = None
is_duplicate         = False

if pipeline_ok and case_type_number:
    print("\n[STEP 2] Checking Rule 2 — idempotency...")

    doc_type = {"OC": "OC", "OS": "OS", "NC": "NC", "EX": "EX"}.get(case_type)

    if doc_type:
        found = spark.sql(f"""
            SELECT case_id_original
            FROM {GOLD}.approved_documents_master
            WHERE doc_type   = '{doc_type}'
              AND doc_number = '{case_type_number}'
              AND ruc        = '{supplier_ruc}'
            LIMIT 1
        """).first()
        if found:
            is_duplicate         = True
            duplicate_of_case_id = found["case_id_original"]

    if is_duplicate:
        print(f"  ⚠ DUPLICATE — original: {duplicate_of_case_id}")
    else:
        print("  ✓ No duplicates found")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 3 — Apply all business rules
# ═══════════════════════════════════════════════════════
failed_validations = []
missing_documents  = []

if pipeline_ok and not is_duplicate:
    print("\n[STEP 3] Applying business rules...")

    # ── Read data from Silver ──
    customers              = set(case["customers"] or [])
    currency               = case["currency"]
    oc_numbers_mentioned   = list(case["oc_numbers_mentioned"]   or [])
    guia_numbers_mentioned = list(case["guia_numbers_mentioned"] or [])
    hes_numbers_mentioned  = list(case["hes_numbers_mentioned"]  or [])
    os_numbers_mentioned   = list(case["os_numbers_mentioned"]   or [])
    has_oc_pdf             = case["has_oc_pdf"]
    has_os_pdf             = case["has_os_pdf"]
    has_guia_pdf           = case["has_guia_pdf"]
    has_hes_pdf            = case["has_hes_pdf"]
    sig_daniel_oc        = case["sig_daniel_oc"]
    sig_carlos_oc     = case["sig_carlos_oc"]
    sig_daniel_os        = case["sig_daniel_os"]
    sig_carlos_os     = case["sig_carlos_os"]
    nc_number_from_pdf     = case["nc_number_from_pdf"]

    # ── References in PDFs (for cross-checking) ──
    oc_numbers_in_pdfs   = [oc_number] if oc_number else []
    os_numbers_in_pdfs   = [os_number] if os_number else []
    guia_numbers_in_pdfs = [guia_number] if guia_number else []
    hes_numbers_in_pdfs  = [hes_number] if hes_number else []

    # ── XML_RELATED — skip if not domiciliado ──
    xml_related_labels = {
        "missing_invoice_xml", "no_xml_to_validate_oc", "no_xml_to_validate_guia",
        "no_xml_to_validate_os", "no_xml_to_validate_hes", "invoice_xml_pdf_mismatch",
        "oc_mismatch", "guia_mismatch", "os_mismatch"
    }

    # ── COMMON VALIDATIONS (apply to all types) ──
    rn_customer_is_fabrikam   = len(customers) == 1 and FABRIKAM_RUC in customers
    rn_currency_consistent = currency is not None
    rn_supplier_consistent = supplier_ruc is not None

    if not rn_customer_is_fabrikam:
        failed_validations.append(f"customer_is_not_fabrikam: {customers}")
    if not rn_currency_consistent:
        failed_validations.append("inconsistent_currency")
    if not rn_supplier_consistent:
        failed_validations.append("inconsistent_supplier")

    # ── RN-EX: Supplier exempt from PO ──
    if case_type == "EX":
        # Only validates that the invoice is addressed to Fabrikam
        # The common validations already cover this
        print(f"  → EX: supplier exempt from PO — customer RUC validation only")

    # ── RN-08: Purchase Order ──
    elif case_type == "OC":
        if not has_oc_pdf:
            missing_documents.append("purchase_order_pdf")
            failed_validations.append("missing_oc_pdf")
        else:
            if not oc_numbers_mentioned:
                failed_validations.append("no_xml_to_validate_oc")
            else:
                oc_mentioned_norm = [normalize_doc_number(oc) for oc in oc_numbers_mentioned]
                oc_pdfs_norm      = [normalize_doc_number(oc) for oc in oc_numbers_in_pdfs]
                missing_ocs = [oc for oc in oc_mentioned_norm if oc and oc not in oc_pdfs_norm]
                if missing_ocs:
                    failed_validations.append(f"oc_mismatch: {missing_ocs}")

        # Currency
        oc_currency = case["oracle_currency"]
        if oc_currency and currency and oc_currency != currency:
            failed_validations.append("oc_currency_mismatch")

        # Signatures
        if not sig_daniel_oc:
            failed_validations.append("missing_signature_daniel_ortiz_oc")
            missing_documents.append("purchase_order_pdf_signed")
        if not sig_carlos_oc:
            failed_validations.append("missing_signature_carlos_rojas_oc")
            if "purchase_order_pdf_signed" not in missing_documents:
                missing_documents.append("purchase_order_pdf_signed")

        # Despatch note
        if not has_guia_pdf:
            missing_documents.append("despatch_note_pdf")
            failed_validations.append("missing_guia_pdf")
        else:
            if not guia_numbers_mentioned:
                failed_validations.append("no_xml_to_validate_guia")
            else:
                missing_guias = [g for g in guia_numbers_mentioned if g not in guia_numbers_in_pdfs]
                if missing_guias:
                    failed_validations.append(f"guia_mismatch: {missing_guias}")

            # Validate the despatch note against the Oracle Bill of Lading
            if guia_numbers_mentioned and oracle_bills_of_lading:
                guia_raw = guia_numbers_mentioned[0]
                matched  = any(bol_matches(guia_raw, b) for b in oracle_bills_of_lading if b)
                if not matched:
                    failed_validations.append(f"guia_not_in_oracle_bol: {guia_raw}")
                    print(f"  ✗ Guía {normalize_bol(guia_raw)} not found in Oracle BoL {[normalize_bol(b) for b in oracle_bills_of_lading[:3]]}")
                else:
                    print(f"  ✓ Guía {guia_raw} matched Oracle BoL")

    # ── RN-09: Service Order ──
    elif case_type == "OS":
        if not has_os_pdf:
            missing_documents.append("service_order_pdf")
            failed_validations.append("missing_os_pdf")
        else:
            if not os_numbers_mentioned:
                failed_validations.append("no_xml_to_validate_os")
            else:
                os_mentioned_norm = [normalize_doc_number(o) for o in os_numbers_mentioned]
                os_pdfs_norm      = [normalize_doc_number(o) for o in os_numbers_in_pdfs]
                missing_os = [o for o in os_mentioned_norm if o and o not in os_pdfs_norm]
                if missing_os:
                    failed_validations.append(f"os_mismatch: {missing_os}")

        # Currency
        os_currency = case["oracle_currency"]
        if os_currency and currency and os_currency != currency:
            failed_validations.append("os_currency_mismatch")

        # Signatures
        if not sig_daniel_os:
            failed_validations.append("missing_signature_daniel_ortiz_os")
            missing_documents.append("service_order_pdf_signed")
        if not sig_carlos_os:
            failed_validations.append("missing_signature_carlos_rojas_os")
            if "service_order_pdf_signed" not in missing_documents:
                missing_documents.append("service_order_pdf_signed")

        # HES
        if not has_hes_pdf and not hes_numbers_mentioned:
            missing_documents.append("hes_pdf")
            failed_validations.append("missing_hes")
        else:
            if hes_numbers_mentioned and oracle_receipt_numbers:
                hes_norm      = normalize_hes(hes_numbers_mentioned[0])
                receipts_norm = [normalize_hes(r) for r in oracle_receipt_numbers]
                if hes_norm not in receipts_norm:
                    failed_validations.append(f"hes_not_in_oracle_receipts: {hes_numbers_mentioned[0]}")
                    print(f"  ✗ HES {hes_norm} not found in Oracle receiptNumbers")
                else:
                    print(f"  ✓ HES {hes_norm} matched Oracle receiptNumber")

    # ── RN-07: Credit Note ──
    elif case_type == "NC":
        if not nc_number_from_pdf:
            missing_documents.append("credit_note_pdf")
            failed_validations.append("missing_credit_note_pdf")
        else:
            nc_xml_numbers = [n for n in list(case["credit_note_numbers"] or [])
                              if n and n != nc_number_from_pdf]
            if nc_xml_numbers and nc_number_from_pdf not in nc_xml_numbers:
                failed_validations.append(f"nc_pdf_mismatch: {nc_number_from_pdf}")

    # ── Filter XML validations if not domiciled ──
    if not is_domiciliado:
        failed_validations = [v for v in failed_validations
                              if v.split(":")[0].strip() not in xml_related_labels]
        missing_documents  = [d for d in missing_documents if d != "invoice_xml"]
        print(f"  → NON-domiciled supplier — XML validations filtered")

    print(f"  rn_customer_is_fabrikam:   {rn_customer_is_fabrikam}")
    print(f"  rn_currency_consistent: {rn_currency_consistent}")
    print(f"  rn_supplier_consistent: {rn_supplier_consistent}")
    if failed_validations:
        print(f"  failed_validations:     {failed_validations}")
    if missing_documents:
        print(f"  missing_documents:      {missing_documents}")

# COMMAND ----------

#═══════════════════════════════════════════════════════
# STEP 4 — Determine final status
# ═══════════════════════════════════════════════════════
final_status          = None
rejection_reason      = None
requires_notification = False
notification_template = None
all_validations_passed = len(failed_validations) == 0 and len(missing_documents) == 0

if pipeline_ok:
    print("\n[STEP 4] Determining final status...")

    if is_duplicate:
        final_status          = "duplicate"
        rejection_reason      = f"already_processed_in_{duplicate_of_case_id}"
        requires_notification = False
        notification_template = None

    elif case_type in ("unknown", "mixed", None):
        final_status          = "manual_review"
        rejection_reason      = f"case_type_not_classified: {case_type}"
        requires_notification = False
        notification_template = None

    elif all_validations_passed:
        final_status          = "approved"
        requires_notification = False
        notification_template = None

    elif missing_documents:
        final_status          = "pending_documentation"
        requires_notification = True
        notification_template = "missing_documents"

    else:
        final_status          = "rejected"
        rejection_reason      = ", ".join(failed_validations)
        requires_notification = True
        notification_template = "validation_failed"

    print(f"  → final_status:          {final_status}")
    print(f"  → all_validations_passed:{all_validations_passed}")
    print(f"  → requires_notification: {requires_notification}")
    if rejection_reason:
        print(f"  → rejection_reason:      {rejection_reason}")

# COMMAND ----------

#═══════════════════════════════════════════════════════
# STEP 5 — Write gold.cases
# ═══════════════════════════════════════════════════════
processed_at = datetime.now(timezone.utc)

if pipeline_ok:
    print("\n[STEP 5] Writing gold.cases...")

    gold_row = [{
        "case_id":              CASE_ID,
        "thread_id":            CONVERSATION_ID,
        "message_id":           MESSAGE_ID,
        "case_type":            case_type,
        "case_type_number":     case_type_number,
        "final_status":         final_status,
        "supplier_ruc":         case["supplier_ruc"],
        "supplier_name":        case["supplier_name"],
        "currency":             case["currency"],
        "total_amount":         case["total_amount_sum"],
        "payment_days":         case["payment_days"],
        "invoice_numbers":      case["invoice_numbers"],
        "credit_note_number":   credit_note_number,
        "doc_serie":            case["doc_serie"],
        "doc_numero":           case["doc_numero"],
        "doc_tipo_comprob":     case["doc_tipo_comprob"],
        "doc_issue_date":       case["doc_issue_date"],
        "oc_number":            oc_number,
        "os_number":            os_number,
        "guia_number":          guia_number,
        "hes_number":           hes_number,
        "failed_validations":   failed_validations,
        "rejection_reason":     rejection_reason,
        "missing_documents":    missing_documents,
        "is_duplicate":         is_duplicate,
        "duplicate_of_case_id": duplicate_of_case_id,
        "is_domiciliado":       is_domiciliado,
        "requires_notification":  requires_notification,
        "notification_template":  notification_template,
        "consolidated_pdf_path":  consolidated_pdf_path,
        "consolidated_pdf_name":  consolidated_pdf_name,
        "consolidated_xml_path":  consolidated_xml_path,
        "consolidated_xml_name":  consolidated_xml_name,
        "processed_at":           processed_at,
    }]

    gold_schema = StructType([
        StructField("case_id",               StringType(),            False),
        StructField("thread_id",             StringType(),            True),
        StructField("message_id",            StringType(),            True),
        StructField("case_type",             StringType(),            True),
        StructField("case_type_number",      StringType(),            True),
        StructField("final_status",          StringType(),            True),
        StructField("supplier_ruc",          StringType(),            True),
        StructField("supplier_name",         StringType(),            True),
        StructField("currency",              StringType(),            True),
        StructField("total_amount",          DoubleType(),            True),
        StructField("payment_days",          IntegerType(),           True),
        StructField("invoice_numbers",       ArrayType(StringType()), True),
        StructField("credit_note_number",    StringType(),            True),
        StructField("doc_serie",             StringType(),            True),
        StructField("doc_numero",            StringType(),            True),
        StructField("doc_tipo_comprob",      StringType(),            True),
        StructField("doc_issue_date",        StringType(),            True),
        StructField("oc_number",             StringType(),            True),
        StructField("os_number",             StringType(),            True),
        StructField("guia_number",           StringType(),            True),
        StructField("hes_number",            StringType(),            True),
        StructField("failed_validations",    ArrayType(StringType()), True),
        StructField("rejection_reason",      StringType(),            True),
        StructField("missing_documents",     ArrayType(StringType()), True),
        StructField("is_duplicate",          BooleanType(),           True),
        StructField("duplicate_of_case_id",  StringType(),            True),
        StructField("is_domiciliado",        BooleanType(),           True),
        StructField("requires_notification",  BooleanType(),           True),
        StructField("notification_template",  StringType(),            True),
        StructField("consolidated_pdf_path",  StringType(),            True),
        StructField("consolidated_pdf_name",  StringType(),            True),
        StructField("consolidated_xml_path",  StringType(),            True),
        StructField("consolidated_xml_name",  StringType(),            True),
        StructField("processed_at",           TimestampType(),         False),
    ])

    spark.createDataFrame(gold_row, schema=gold_schema) \
         .write.mode("append") \
         .saveAsTable(f"{GOLD}.cases")

    print("  ✓ Written")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 5.5 — Write to cases_pending_review if applicable
# ═══════════════════════════════════════════════════════
if pipeline_ok and final_status not in ("duplicate",):
    # Read email context to enrich the record
    email_ctx_gold = spark.sql(f"""
        SELECT subject, sender
        FROM {CATALOG}.bronze.emails_raw
        WHERE case_id = '{CASE_ID}' AND message_id = '{MESSAGE_ID}'
        LIMIT 1
    """).first()
    subj_gold   = email_ctx_gold["subject"] if email_ctx_gold else None
    sender_gold = email_ctx_gold["sender"]  if email_ctx_gold else REMITENTE

    write_pending_review(
        case_type=case_type,
        case_type_number=case_type_number,
        supplier_ruc=case["supplier_ruc"],
        supplier_name=case["supplier_name"],
        final_status=final_status,
        failed_validations=failed_validations,
        missing_documents=missing_documents,
        source_stage="gold",
        email_subject=subj_gold,
        email_sender=sender_gold,
    )

# COMMAND ----------

#═══════════════════════════════════════════════════════
# STEP 6 — If approved, register in approved_documents_master
# ═══════════════════════════════════════════════════════
if pipeline_ok and final_status == "approved":
    print("\n[STEP 6] Registering in approved_documents_master...")

    if case_type_number and supplier_ruc and case_type in ("OC", "OS", "NC"):
        doc_type = case_type

        approved_row = [{
            "doc_key":          f"{doc_type}:{case_type_number}:{supplier_ruc}",
            "doc_type":         doc_type,
            "doc_number":       case_type_number,
            "ruc":              supplier_ruc,
            "case_id_original": CASE_ID,
            "approved_at":      processed_at,
        }]

        approved_schema = StructType([
            StructField("doc_key",          StringType(),    False),
            StructField("doc_type",         StringType(),    False),
            StructField("doc_number",       StringType(),    False),
            StructField("ruc",              StringType(),    False),
            StructField("case_id_original", StringType(),    False),
            StructField("approved_at",      TimestampType(), False),
        ])

        spark.createDataFrame(approved_row, schema=approved_schema) \
             .write.mode("append") \
             .saveAsTable(f"{GOLD}.approved_documents_master")

        print(f"  ✓ Registered: {doc_type} {case_type_number}")
    else:
        print("  [WARN] case_type_number or supplier_ruc is None — skipping")
else:
    if pipeline_ok:
        print(f"\n[STEP 6] Skipped — case not approved ({final_status})")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 7 — Update control.threads
# ═══════════════════════════════════════════════════════
if pipeline_ok:
    print("\n[STEP 7] Updating control.threads...")

    if final_status == "approved":
        new_thread_status = "closed"
        closure_reason    = "case_approved"
    elif final_status == "rejected":
        new_thread_status = "closed"
        closure_reason    = "case_rejected"
    elif final_status == "duplicate":
        new_thread_status = "closed"
        closure_reason    = "case_duplicate"
    elif final_status == "manual_review":
        new_thread_status = "closed"
        closure_reason    = "manual_review"
    else:
        new_thread_status = "active"
        closure_reason    = None

    if new_thread_status == "closed":
        spark.sql(f"""
            UPDATE {CONTROL}.threads
            SET thread_status  = 'closed',
                closed_at      = current_timestamp(),
                closure_reason = '{closure_reason}'
            WHERE thread_id = '{CONVERSATION_ID}'
        """)
        print(f"  ✓ Thread closed ({closure_reason})")
    else:
        print("  → Thread remains active (pending_documentation)")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# STEP 8 — Send notification if applicable
# ═══════════════════════════════════════════════════════
if pipeline_ok and requires_notification:
    print(f"\n[STEP 8] Sending notification ({notification_template})...")

    if notification_template == "missing_documents":
        notify_provider(
            case_id=CASE_ID,
            original_message_id=MESSAGE_ID,
            remitente=REMITENTE,
            template="missing_documents",
            payload={"missing_documents": missing_documents},
        )
    elif notification_template == "validation_failed":
        notify_provider(
            case_id=CASE_ID,
            original_message_id=MESSAGE_ID,
            remitente=REMITENTE,
            template="validation_failed",
            payload={"failed_validations": failed_validations},
        )

elif pipeline_ok:
    print("\n[STEP 8] Skipped — no notification required")

# COMMAND ----------


#═══════════════════════════════════════════════════════
# STEP 9 — Closing log
# ═══════════════════════════════════════════════════════
end_time = datetime.now(timezone.utc)

if pipeline_ok:
    log_control(
        CONTROL, stage="gold", sub_stage="business_rules", status="success",
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
        output_summary={
            "case_type":             case_type,
            "final_status":          final_status,
            "is_duplicate":          is_duplicate,
            "duplicate_of":          duplicate_of_case_id,
            "requires_notification": requires_notification,
        },
        started_at=step_start,
        ended_at=end_time
    )

# If the pipeline failed before reaching STEP 5 — record in pending_review
if not pipeline_ok:
    try:
        email_ctx_fail = spark.sql(f"""
            SELECT subject, sender
            FROM {CATALOG}.bronze.emails_raw
            WHERE case_id = '{CASE_ID}' AND message_id = '{MESSAGE_ID}'
            LIMIT 1
        """).first()
        subj_fail   = email_ctx_fail["subject"] if email_ctx_fail else None
        sender_fail = email_ctx_fail["sender"]  if email_ctx_fail else REMITENTE

        write_pending_review(
            case_type=case_type,
            case_type_number=case_type_number if 'case_type_number' in dir() else None,
            supplier_ruc=case["supplier_ruc"] if case else None,
            supplier_name=case["supplier_name"] if case else None,
            final_status=exit_reason or "gold_failed",
            failed_validations=[exit_reason] if exit_reason else [],
            missing_documents=[],
            source_stage="gold_failed",
            email_subject=subj_fail,
            email_sender=sender_fail,
        )
    except Exception as ex:
        print(f"  [PENDING_REVIEW] Error: {ex}")

print(f"\n{'='*60}")
print(f"GOLD COMPLETED")
print(f"  case_id:      {CASE_ID}")
print(f"  case_type:    {case_type}")
print(f"  status:       {'success' if pipeline_ok else exit_status}")
print(f"  final_status: {final_status}")
if requires_notification and pipeline_ok:
    print(f"  notification: {notification_template}")
if not pipeline_ok:
    print(f"  exit_reason:  {exit_reason}")
print(f"  duration:     {(end_time - step_start).total_seconds():.1f}s")
print(f"{'='*60}")