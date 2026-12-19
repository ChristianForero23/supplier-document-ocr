# Databricks notebook source
# MAGIC %run /Shared/service_desk_agent_poc_V1.1/notifications/notify

# COMMAND ----------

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


# ═══════════════════════════════════════════════════════
# 1. IMPORTS AND CONFIGURATION
# ═══════════════════════════════════════════════════════
import sys, json, uuid, base64, re, time, hashlib
from datetime import datetime, timezone
from xml.etree import ElementTree as ET
 
sys.path.insert(0, "/Workspace/Shared/service_desk_agent_poc_V1.1/bronze")
from helpers import log_control, merge_dataframe, upsert_case_state, enqueue_notification, run_with_retries, safe_json_loads, validate_extraction_fields, write_model_audit, classify_error
 
import httpx
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient
 
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, DoubleType, ArrayType
)
 
# ── ADLS credentials (move to Key Vault before production) ──
STORAGE_ACCOUNT = "adlsfabrikamsdapocdev001"
TENANT_ID       = "00000000-0000-0000-0000-000000000001"
CLIENT_ID       = "00000000-0000-0000-0000-000000000002"
CLIENT_SECRET   = "<REPLACE_SECRET>"
 
# ── Catalog ──
CATALOG = "supplier_desk"
SILVER  = f"{CATALOG}.silver"
BRONZE  = f"{CATALOG}.bronze"
GOLD    = f"{CATALOG}.gold"
CONTROL = f"{CATALOG}.control"
 
# ── Fabrikam ──
FABRIKAM_RUC       = "20000000001"
TESORERIA_EMAIL = "tesoreria1@example.com, tesoreria2@example.com"
 
# ── Model endpoint ──
DATABRICKS_TOKEN = "<REPLACE_SECRET>"
WORKSPACE_URL    = "https://adb-0000000000000000.0.azuredatabricks.net"
MODEL_ENDPOINT   = "ep-fabrikam-sda-gpt5-poc-dev-001"
PROMPT_VERSION   = "v1.0"
 
# ── UBL namespaces ──
NS = {
    "cbc": "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2",
    "cac": "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2",
}
 
DOC_TYPE_MAP = {
    "01": "invoice",
    "03": "invoice",
    "07": "credit_note",
    "08": "debit_note",
}


def post_model_with_retry(payload: dict, *, timeout: int = 120) -> tuple[dict, int]:
    """Calls the model endpoint with retry and returns (json_response, latency_ms)."""
    headers = {
        "Authorization": f"Bearer {DATABRICKS_TOKEN}",
        "Content-Type":  "application/json"
    }

    def _call():
        t0 = time.time()
        response = httpx.post(
            f"{WORKSPACE_URL}/serving-endpoints/{MODEL_ENDPOINT}/invocations",
            headers=headers,
            json=payload,
            timeout=timeout
        )
        response.raise_for_status()
        return response.json(), int((time.time() - t0) * 1000)

    return run_with_retries(_call, max_attempts=3, operation_name="model_endpoint")

def parse_model_json(raw: str, *, context: str) -> dict:
    return safe_json_loads(raw, context=context)

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2. STEP 0 — Validate Bronze status
# ═══════════════════════════════════════════════════════
step_start  = datetime.now(timezone.utc)
pipeline_ok = True
exit_reason = None
exit_status = "success"
 
print("\n[STEP 0] Validating Bronze status...")
 
bronze_status = spark.sql(f"""
    SELECT status
    FROM {CONTROL}.process_log
    WHERE case_id = '{CASE_ID}'
      AND stage   = 'bronze'
    ORDER BY inserted_at DESC
    LIMIT 1
""").first()
 
if not bronze_status:
    pipeline_ok = False
    exit_reason = "no_bronze_record"
    exit_status = "skipped"
    print("  ✗ No Bronze record found")
 
elif bronze_status["status"] == "failed":
    pipeline_ok = False
    exit_reason = "bronze_failed"
    exit_status = "skipped"
    print("  ✗ Bronze failed — recorded for manual review")
 
elif bronze_status["status"] != "success":
    pipeline_ok = False
    exit_reason = f"bronze_{bronze_status['status']}"
    exit_status = "skipped"
    print(f"  → Bronze status = '{bronze_status['status']}' — already handled")
 
if pipeline_ok:
    print("  ✓ Bronze OK")
    log_control(
        CONTROL, stage="silver", sub_stage="extraction", status="started",
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID
    )
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_extraction", current_status="running", is_reprocessable=True
    )

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. STEP 0.5 — Read the email body (always)
# ═══════════════════════════════════════════════════════
requires_body_analysis = False
email_record           = None
 
if pipeline_ok:
    email_record = spark.sql(f"""
        SELECT requires_body_analysis, body_preview, body, subject, sender
        FROM {BRONZE}.emails_raw
        WHERE case_id    = '{CASE_ID}'
          AND message_id = '{MESSAGE_ID}'
        LIMIT 1
    """).first()
 
    if email_record:
        requires_body_analysis = email_record["requires_body_analysis"] or False
        print(f"\n[STEP 0.5] requires_body_analysis: {requires_body_analysis}")
        print(f"body available: {bool(email_record['body'] or email_record['body_preview'])}")
    else:
        print("\n[STEP 0.5] No email record found in bronze.emails_raw")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 4. STEP 0.6a — Extract reception / intake (ingreso) / HES / ODF code from the body
# ═══════════════════════════════════════════════════════
# Always runs — the code may come in the body even when there are attachments.
# IMPORTANT:
# - The hes_from_body variable is kept so as not to break the downstream flow.
# - doc_class = "hes" is kept for compatibility with existing rules.
# - The actual code type is stored in doc_type_code: HES / ODF / RECEPCION / INGRESO / OTHER.

hes_from_body = None

if pipeline_ok and email_record:
    body_text  = email_record["body"] or email_record["body_preview"] or ""
    body_clean = re.sub(r'<[^>]+>', ' ', body_text)
    body_clean = re.sub(r'\s+', ' ', body_clean).strip()[:2000]

    if body_clean:
        print("\n[STEP 0.6a] Scanning email body for reception / ingreso / HES / ODF code...")

        RECEPTION_CODE_PROMPT = f"""You are an assistant extracting reception, service entry, income or intake codes from an email body.

Look for any operational code related to reception, service entry, income, intake or document reception.

Accepted labels or aliases include, but are not limited to:
- HES
- Hoja de Entrada de Servicios
- Número de recepción
- Numero de recepcion
- N° Recepción
- Nro Recepción
- Recepción
- Número de ingreso
- Numero de ingreso
- N° Ingreso
- Nro Ingreso
- ODF

Also look for:
- ORD or order number, if mentioned
- Amount and currency, if mentioned

Important rules:
- Do not extract invoice numbers as reception codes unless they are explicitly labeled as reception, ingreso, HES or ODF.
- Do not extract RUC, NIT, invoice, factura, serie, guía or remisión numbers unless they are explicitly labeled as reception, ingreso, HES or ODF.
- Return the exact code value found.
- Return the exact label that appeared in the email body if possible.
- If several valid codes are found, return the one most clearly related to reception, ingreso, HES or ODF.

Email subject: {email_record['subject'] or ''}
Email body:
{body_clean}

Respond ONLY with valid JSON, no markdown:
{{
  "code_found": true or false,
  "code_number": "string or null",
  "code_label": "string or null",
  "code_type": "HES or ODF or RECEPCION or INGRESO or OTHER or null",
  "ord_number": "string or null",
  "amount": "string or null",
  "currency": "USD or PEN or null",
  "confidence": 0.0
}}"""

        try:
            model_data, latency_ms = post_model_with_retry({
                "messages":    [{"role": "user", "content": RECEPTION_CODE_PROMPT}],
                "max_tokens":  250,
                "temperature": 0.0,
            }, timeout=60)

            raw = model_data["choices"][0]["message"]["content"].strip()
            hes_result = parse_model_json(raw, context="reception_code_body_scan")
            usage = model_data.get("usage", {})

            write_model_audit(
                CONTROL,
                case_id=CASE_ID,
                attachment_id="email_body",
                model_name=MODEL_ENDPOINT,
                prompt_version=PROMPT_VERSION,
                prompt_hash=hashlib.sha256(RECEPTION_CODE_PROMPT.encode("utf-8")).hexdigest(),
                tokens_input=usage.get("prompt_tokens", 0),
                tokens_output=usage.get("completion_tokens", 0),
                latency_ms=latency_ms,
                confidence_score=float(hes_result.get("confidence") or 0),
                extraction_ref="reception_code_body_scan",
                status="success"
            )

            if hes_result.get("code_found") and hes_result.get("code_number"):
                code_number = hes_result.get("code_number")
                code_label  = hes_result.get("code_label")
                code_type   = (hes_result.get("code_type") or "OTHER").upper()

                print(f"  → Reception/Ingreso/HES/ODF code found in body: {code_number}")
                print(f"  → Label: {code_label}")
                print(f"  → Type: {code_type}")
                print(f"  → ORD: {hes_result.get('ord_number')}")
                print(f"  → confidence: {hes_result.get('confidence')}")

                amount_raw = hes_result.get("amount")

                try:
                    amount_clean = float(
                        str(amount_raw)
                        .replace(",", "")
                        .replace("S/", "")
                        .replace("PEN", "")
                        .replace("USD", "")
                        .replace("$", "")
                        .strip()
                    ) if amount_raw else None
                except (ValueError, AttributeError) as e:
                    print(f"  [WARN] Invalid amount: {e}")
                    amount_clean = None

                hes_from_body = {
                    "extraction_id":      str(uuid.uuid4()),
                    "case_id":            CASE_ID,
                    "attachment_id":      "email_body",

                    # Kept as "hes" so as not to break existing downstream logic.
                    # The actual code type is stored in doc_type_code.
                    "doc_class":          "hes",

                    "extraction_source":  "maverick_body",
                    "doc_number":         code_number,
                    "doc_series":         None,
                    "doc_type_code":      code_type,
                    "issue_date":         None,
                    "supplier_ruc":       None,
                    "supplier_name":      None,
                    "customer_ruc":       FABRIKAM_RUC,
                    "customer_name":      "MINERA FABRIKAM NORTE S.A.",
                    "currency":           hes_result.get("currency"),
                    "total_amount":       amount_clean,
                    "payment_days":       None,
                    "referenced_oc":      hes_result.get("ord_number"),
                    "referenced_guia":    None,

                    # If it really is an HES, it is also stored as referenced_hes.
                    # If it is ODF / RECEPCION / INGRESO, it stays as doc_number.
                    "referenced_hes":     code_number if code_type == "HES" else None,

                    "referenced_invoice": None,
                    "confidence_score":   hes_result.get("confidence", 0.85),
                    "extraction_status":  "extracted",
                    "model_name":         MODEL_ENDPOINT,
                    "prompt_version":     PROMPT_VERSION,
                    "tokens_input":       usage.get("prompt_tokens", 0),
                    "tokens_output":      usage.get("completion_tokens", 0),
                    "extracted_json":     json.dumps(hes_result, ensure_ascii=False),
                    "signature_daniel_ortiz": None,
                    "signature_carlos_rojas": None,
                    "extracted_at":       datetime.now(timezone.utc),
                }

            else:
                print("  → No reception / ingreso / HES / ODF code found in body")

        except Exception as e:
            write_model_audit(
                CONTROL,
                case_id=CASE_ID,
                attachment_id="email_body",
                model_name=MODEL_ENDPOINT,
                prompt_version=PROMPT_VERSION,
                extraction_ref="reception_code_body_scan",
                status="failed",
                error_type=classify_error(e),
                error_message=str(e)
            )
            print(f"  ✗ Reception / ingreso / HES / ODF body scan failed: {e}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 4. STEP 0.6b — Classify the body if there are no attachments (requires_body_analysis)
# ═══════════════════════════════════════════════════════
body_classification  = None
body_analysis_result = {}
 
if pipeline_ok and requires_body_analysis and email_record:
    print("\n[STEP 0.6b] Classifying email body with Maverick (no attachments)...")
 
    body_text  = email_record["body"] or email_record["body_preview"] or ""
    body_clean = re.sub(r'<[^>]+>', ' ', body_text)
    body_clean = re.sub(r'\s+', ' ', body_clean).strip()[:2000]
 
    BODY_PROMPT = f"""You are an assistant that classifies supplier emails for a mining company (Minera Fabrikam Norte).
 
Analyze the following email and classify it into ONE of these categories:
 
- "payment_inquiry": email related to payment status, payment dates, or payment questions (RN-01)
- "advertisement": promotional content, advertising, or unsolicited commercial communication (RN-02)
- "quote_request": request for quotation or pricing information (RN-03)
- "hes_notification": Fabrikam internal staff confirming service reception (contains HES number, ORD number, amount)
- "invoice_submission": supplier wants to submit invoice for payment but forgot to attach documents
- "unknown": cannot determine intent
 
Email subject: {email_record['subject'] or ''}
Email sender:  {email_record['sender'] or ''}
Email body:
{body_clean}
 
Respond ONLY with valid JSON, no markdown:
{{
  "classification": "payment_inquiry | advertisement | quote_request | hes_notification | invoice_submission | unknown",
  "confidence": 0.0,
  "reasoning": "brief explanation in Spanish"
}}"""
 
    try:
        model_data, latency_ms = post_model_with_retry({
            "messages":    [{"role": "user", "content": BODY_PROMPT}],
            "max_tokens":  200,
            "temperature": 0.0,
        }, timeout=60)
        raw = model_data["choices"][0]["message"]["content"].strip()
        body_analysis_result = parse_model_json(raw, context="body_classification")
        usage = model_data.get("usage", {})
        write_model_audit(
            CONTROL, case_id=CASE_ID, attachment_id="email_body",
            model_name=MODEL_ENDPOINT, prompt_version=PROMPT_VERSION,
            prompt_hash=hashlib.sha256(BODY_PROMPT.encode("utf-8")).hexdigest(),
            tokens_input=usage.get("prompt_tokens", 0), tokens_output=usage.get("completion_tokens", 0),
            latency_ms=latency_ms, confidence_score=float(body_analysis_result.get("confidence") or 0),
            extraction_ref="body_classification", status="success"
        )
        body_classification  = body_analysis_result.get("classification", "unknown")
 
        print(f"  → classification: {body_classification}")
        print(f"  → confidence:     {body_analysis_result.get('confidence')}")
        print(f"  → reasoning:      {body_analysis_result.get('reasoning')}")
 
    except Exception as e:
        body_classification  = "unknown"
        body_analysis_result = {"error": str(e)}
        write_model_audit(
            CONTROL, case_id=CASE_ID, attachment_id="email_body",
            model_name=MODEL_ENDPOINT, prompt_version=PROMPT_VERSION,
            extraction_ref="body_classification", status="failed",
            error_type=classify_error(e), error_message=str(e)
        )
        print(f"  ✗ Body classification failed: {e}")
 
    # ── Act according to the classification ──
    if body_classification == "payment_inquiry":
        pipeline_ok = False
        exit_reason = "payment_inquiry"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="skipped",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            output_summary={"reason": "payment_inquiry", "reasoning": body_analysis_result.get("reasoning")},
            started_at=step_start
        )
        enqueue_notification(
            GOLD, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            original_message_id=MESSAGE_ID, supplier_ruc=None,
            template="payment_inquiry", payload={}
        )
        print(f"  → RN-01 payment inquiry — redirected to Treasury")
 
    elif body_classification == "advertisement":
        pipeline_ok = False
        exit_reason = "advertisement"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="skipped",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            output_summary={"reason": "advertisement"},
            started_at=step_start
        )
        print(f"  → RN-02 advertisement — discarded without notification")
 
    elif body_classification == "quote_request":
        pipeline_ok = False
        exit_reason = "quote_request"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="skipped",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            output_summary={"reason": "quote_request", "reasoning": body_analysis_result.get("reasoning")},
            started_at=step_start
        )
        enqueue_notification(
            GOLD, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            original_message_id=MESSAGE_ID, supplier_ruc=None,
            template="quote_request", payload={}
        )
        print(f"  → RN-03 quote request — redirected to Treasury")
 
    elif body_classification == "hes_notification":
        # Already handled in STEP 0.6a — hes_from_body is already set
        print(f"  → HES notification (no attachments) — already extracted in STEP 0.6a")
 
    elif body_classification == "invoice_submission":
        pipeline_ok = False
        exit_reason = "invoice_submission_no_attachments"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="skipped",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            output_summary={"reason": "invoice_submission_no_attachments"},
            started_at=step_start
        )
        enqueue_notification(
            GOLD, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            original_message_id=MESSAGE_ID, supplier_ruc=None,
            template="missing_documents", payload={"missing_documents": ["invoice_xml", "invoice_pdf"]}
        )
        print(f"  → Invoice submission without attachments — supplier notified")
 
    else:  # unknown
        pipeline_ok = False
        exit_reason = "body_classification_unknown"
        exit_status = "skipped"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="skipped",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            output_summary={"reason": "body_classification_unknown"},
            started_at=step_start
        )
        print(f"  → Unknown classification — recorded for manual review without notifying the supplier")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. HELPERS — ADLS
# ═══════════════════════════════════════════════════════
_adls_service_client = None
_fs_clients = {}

def get_adls_service_client():
    global _adls_service_client
    if _adls_service_client is None:
        credential = ClientSecretCredential(TENANT_ID, CLIENT_ID, CLIENT_SECRET)
        _adls_service_client = DataLakeServiceClient(
            account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
            credential=credential,
        )
    return _adls_service_client

def get_fs_client(filesystem: str):
    if filesystem not in _fs_clients:
        _fs_clients[filesystem] = get_adls_service_client().get_file_system_client(filesystem)
    return _fs_clients[filesystem]

def read_file_bytes(filesystem: str, path: str) -> bytes:
    return get_fs_client(filesystem).get_file_client(path).download_file().readall()

# ═══════════════════════════════════════════════════════
# XML PARSER — UBL 2.1 SUNAT
# ═══════════════════════════════════════════════════════
def parse_xml_invoice(content: bytes) -> dict:
    """Extracts fields from a UBL 2.1 electronic invoice/credit note."""
    
    def get(element, path):
        el = element.find(path, NS)
        return el.text.strip() if el is not None and el.text else None
    
    root = ET.fromstring(content)
    
    # Determine the type from the root tag
    tag = root.tag.split("}")[-1] if "}" in root.tag else root.tag
    if tag == "CreditNote":
        doc_type_code = "07"
        doc_class     = "credit_note"
    elif tag == "DebitNote":
        doc_type_code = "08"
        doc_class     = "debit_note"
    else:  # Invoice
        doc_type_code = get(root, "cbc:InvoiceTypeCode") or "01"
        doc_class     = DOC_TYPE_MAP.get(doc_type_code, "invoice")
    
    # Full ID and split
    doc_id = get(root, "cbc:ID")
    serie  = doc_id.split("-")[0] if doc_id and "-" in doc_id else doc_id
    numero = doc_id.split("-")[1] if doc_id and "-" in doc_id else None
    
    issue_date    = get(root, "cbc:IssueDate")
    currency_code = get(root, "cbc:DocumentCurrencyCode")
    
    # Supplier (issuer)
    supplier_ruc  = get(root, "cac:AccountingSupplierParty/cac:Party/cac:PartyIdentification/cbc:ID")
    supplier_name = get(root, "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:RegistrationName") \
                 or get(root, "cac:AccountingSupplierParty/cac:Party/cac:PartyName/cbc:Name")
    
    # Customer (recipient)
    customer_ruc  = get(root, "cac:AccountingCustomerParty/cac:Party/cac:PartyIdentification/cbc:ID")
    customer_name = get(root, "cac:AccountingCustomerParty/cac:Party/cac:PartyLegalEntity/cbc:RegistrationName")
    
    # Amount
    monto = get(root, "cac:LegalMonetaryTotal/cbc:PayableAmount")
    
    # Purchase order (PO or SO)
    oc = get(root, "cac:OrderReference/cbc:ID")
    
    # Despatch note (DespatchDocumentReference)
    guia = None
    desp = root.find("cac:DespatchDocumentReference", NS)
    if desp is not None:
        guia = get(desp, "cbc:ID")
    
    # Reference to the original invoice (for credit notes)
    referenced_invoice = None
    if doc_class == "credit_note":
        billing_ref = root.find("cac:BillingReference/cac:InvoiceDocumentReference", NS)
        if billing_ref is not None:
            referenced_invoice = get(billing_ref, "cbc:ID")
    
    # Payment days (Cuota001 → PaymentDueDate vs IssueDate)
    dias_pago = None
    for pt in root.findall("cac:PaymentTerms", NS):
        pt_id = get(pt, "cbc:ID")
        means = get(pt, "cbc:PaymentMeansID")
        if means and "Cuota" in means:
            due_date = get(pt, "cbc:PaymentDueDate")
            if issue_date and due_date:
                try:
                    delta = datetime.strptime(due_date, "%Y-%m-%d") - datetime.strptime(issue_date, "%Y-%m-%d")
                    dias_pago = delta.days
                    break
                except Exception as e:
                    # Extraction is not stopped for an invalid PaymentDueDate, but it remains visible in the logs.
                    print(f"    [WARN] Invalid PaymentTerms in XML: {e}")
    
    return {
        "doc_class":           doc_class,
        "doc_type_code":       doc_type_code,
        "doc_number":          doc_id,
        "doc_series":          serie,
        "issue_date":          issue_date,
        "supplier_ruc":        supplier_ruc,
        "supplier_name":       supplier_name,
        "customer_ruc":        customer_ruc,
        "customer_name":       customer_name,
        "currency":            currency_code,
        "total_amount":        float(monto) if monto else None,
        "payment_days":        dias_pago,
        "referenced_oc":       oc,
        "referenced_guia":     guia,
        "referenced_hes":      None,
        "referenced_invoice":  referenced_invoice,
        "confidence_score":    1.0,
        "extraction_status":   "extracted",
    }

def extract_from_image(image_bytes: bytes, file_type: str) -> tuple:
    """Extracts fields from an image using Maverick. Returns (fields, tokens_in, tokens_out)."""
    mime_map  = {"png": "image/png", "jpg": "image/jpeg", "jpeg": "image/jpeg"}
    mime      = mime_map.get(file_type, "image/jpeg")
    image_b64 = base64.b64encode(image_bytes).decode("utf-8")

    content = [
        {"type": "text",      "text":      PDF_EXTRACTION_PROMPT},
        {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{image_b64}"}}
    ]

    payload = {
        "messages":    [{"role": "user", "content": content}],
        "max_tokens":  800,
        "temperature": 0.0,
    }

    data, latency_ms = post_model_with_retry(payload, timeout=120)
    raw = data["choices"][0]["message"]["content"].strip()
    fields = parse_model_json(raw, context=f"image_extraction_{file_type}")
    usage  = data.get("usage", {})

    return fields, usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0), latency_ms

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5.PDF VISION
# ═══════════════════════════════════════════════════════
PDF_EXTRACTION_PROMPT = """You are an expert in Peruvian business documents.
Analyze this PDF and extract the fields below. Read directly from the image.

First identify the document class:
- "invoice": sales invoice ("factura de venta"; has RUC supplier + customer + total amount)
- "credit_note": credit note (explicitly says "Nota de Crédito")
- "purchase_order": Fabrikam purchase order (says "Orden de Compra" + ORD number)
- "service_order": Fabrikam service order (says "Orden de Servicio")
- "despatch_note": despatch note (says "Guía de Remisión")
- "hes": service acceptance ("conformidad de servicio"; says "HES" + number, typically in email body)
- "unknown": if none of the above

Then extract fields. Use null when not present:

{
  "doc_class": "invoice | credit_note | purchase_order | service_order | despatch_note | hes | unknown",
  "doc_number": "full document number (e.g. F022-00175640, ORD0000012906, T022-00333778)",
  "doc_series": "part before dash if applicable",
  "issue_date": "YYYY-MM-DD",
  "supplier_ruc": "11-digit tax ID of issuer (for invoices/credit_notes)",
  "supplier_name": "issuer company name",
  "customer_ruc": "11-digit tax ID of recipient",
  "customer_name": "recipient company name",
  "currency": "USD | PEN | null",
  "total_amount": 0.00,
  "payment_days": 0,
  "referenced_oc": "OC/OS number exactly as printed including prefix and suffix (e.g. ORD0000012906 or ORD0000012906-)",
  "referenced_guia": "guia number if mentioned (e.g. T022-00333778)",
  "referenced_hes": "Service entry number if mentioned. Accepts any of: HES, Número de recepción, N° Recepción, ODF, Recepción, Número de ingreso, Receipt number (e.g. 4519, HES 4519, Recepción 4519)",
  "referenced_invoice": "invoice number referenced (for credit notes)",
  "signatures": {
    "daniel_ortiz": "IMPORTANT: Look carefully at the BOTTOM SECTION of the document for signature blocks. Daniel Ortiz Vega signs as 'Representante Legal' of MINERA FABRIKAM NORTE S.A. His name appears PRINTED BELOW his handwritten signature. Set true if you can see the printed text 'Daniel Ortiz' anywhere in the signature area, false otherwise.",
    "carlos_rojas": "IMPORTANT: Look carefully at the BOTTOM SECTION of the document for signature blocks. Carlos Rojas Pérez signs as 'Gerente de Recursos Humanos' of MINERA FABRIKAM NORTE S.A. His name appears PRINTED BELOW his handwritten signature. Set true if you can see the printed text 'Carlos Rojas' anywhere in the signature area, false otherwise."
  }
}

IMPORTANT ABOUT SIGNATURES: For purchase orders (Orden de Compra) and service orders (Orden de Servicio) from Minera Fabrikam Norte S.A., there are TWO signature blocks at the bottom right of the document. The signatures belong to:
1. Daniel Ortiz Vega — Representante Legal
2. Carlos Rojas Pérez — Gerente de Recursos Humanos
Both names are PRINTED IN TEXT below their respective handwritten signatures. Examine the bottom section of the document very carefully before setting these values to false.

Respond ONLY with valid JSON. No markdown, no extra text."""


def pdf_to_images_b64(pdf_bytes: bytes, max_pages: int = 4, dpi: int = 200) -> list[str]:
    """Converts a PDF into a list of base64 JPEG images."""
    import fitz
    doc = fitz.open(stream=pdf_bytes, filetype="pdf")
    images = []
    for i in range(min(len(doc), max_pages)):
        page = doc[i]
        mat  = fitz.Matrix(dpi/72, dpi/72)
        pix  = page.get_pixmap(matrix=mat)
        images.append(base64.b64encode(pix.tobytes("jpeg")).decode("utf-8"))
    doc.close()
    return images

def extract_from_pdf(pdf_bytes: bytes) -> tuple[dict, int, int, int]:
    """Extracts fields from a PDF using Maverick. Returns (fields, tokens_in, tokens_out)."""
    images_b64 = pdf_to_images_b64(pdf_bytes)
    
    content = [{"type": "text", "text": PDF_EXTRACTION_PROMPT}]
    for img_b64 in images_b64:
        content.append({
            "type": "image_url",
            "image_url": {"url": f"data:image/jpeg;base64,{img_b64}"}
        })
    
    payload = {
        "messages":   [{"role": "user", "content": content}],
        "max_tokens": 800,
        "temperature": 0.0,
    }
    
    data, latency_ms = post_model_with_retry(payload, timeout=120)
    raw = data["choices"][0]["message"]["content"].strip()
    fields = parse_model_json(raw, context="pdf_extraction")
    usage  = data.get("usage", {})
    
    return fields, usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0), latency_ms

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# HELPER — Write to gold.cases_pending_review
# ═══════════════════════════════════════════════════════
def write_pending_review(case_type, case_type_number, supplier_ruc, supplier_name,
                         final_status, failed_validations, missing_documents, source_stage,
                         email_subject=None, email_sender=None):
    """Writes to gold.cases_pending_review — always, with or without case_type_number."""

    context_notes = []
    if email_subject:
        context_notes.append(f"Asunto: {email_subject}")
    if email_sender:
        context_notes.append(f"Remitente: {email_sender}")
    if not case_type_number and context_notes:
        print(f"  [REVIEW] No case number — using email context")

    row = [{
        "review_id":          str(uuid.uuid4()),
        "case_id":            CASE_ID,
        "thread_id":          CONVERSATION_ID,
        "case_type":          case_type,
        "case_type_number":   case_type_number,
        "supplier_ruc":       supplier_ruc,
        "supplier_name":      supplier_name,
        "final_status":       final_status,
        "failed_validations": (failed_validations or []) + context_notes,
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

    review_df = spark.createDataFrame(row, schema=schema)
    merge_dataframe(
        review_df, f"{GOLD}.cases_pending_review",
        "t.case_id = s.case_id AND t.source_stage = s.source_stage AND t.review_status = 'pending'"
    )

    print(f"  [REVIEW] ✓ Written — {case_type or 'unknown'} {case_type_number or 'no-number'} ({source_stage})")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. STEP 1 — Read pending attachments
# ═══════════════════════════════════════════════════════
attachments = []
 
if pipeline_ok and not requires_body_analysis:
    print("\n[STEP 1] Reading pending attachments from Bronze...")
 
    attachments = spark.sql(f"""
        SELECT attachment_id, nombre, extension, ruta_bronze
        FROM {BRONZE}.attachments_raw
        WHERE case_id           = '{CASE_ID}'
          AND is_valid          = true
          AND extraction_status = 'pending'
    """).collect()
 
    if not attachments:
        pipeline_ok = False
        exit_reason = "no_pending_attachments"
        exit_status = "failed"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="failed",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message="No pending valid attachments",
            error_type="business",
            started_at=step_start
        )
        print("  ✗ No pending attachments — recorded for manual review")
    else:
        print(f"  → {len(attachments)} attachments to extract")
elif pipeline_ok and requires_body_analysis:
    print("\n[STEP 1] Skipped — body analysis mode")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 7. STEP 2 — Extract each attachment
# ═══════════════════════════════════════════════════════
extracted_rows = []

# HES from the body — ALWAYS add it if found, regardless of whether there are attachments
if pipeline_ok and hes_from_body:
    extracted_rows.append(hes_from_body)
    print(f"\n[STEP 2] HES from body added: {hes_from_body['doc_number']}")

if pipeline_ok and attachments:
    print("\n[STEP 2] Extracting documents...")

    for att in attachments:
        nombre        = att["nombre"]
        file_type     = att["extension"].lower()
        ruta_bronze   = att["ruta_bronze"]
        attachment_id = att["attachment_id"]
        extraction_id = str(uuid.uuid4())

        print(f"\n  → {nombre} ({file_type})")

        try:
            ruta_parts    = ruta_bronze.split("/", 1)
            ruta_relativa = ruta_parts[1] if len(ruta_parts) > 1 else ruta_bronze
            file_bytes    = read_file_bytes("bronze", ruta_relativa)

            if file_type == "xml":
                fields = parse_xml_invoice(file_bytes)
                if fields.get("doc_class") == "cdr":
                    print(f"    → CDR skipped")
                    continue
                model_name     = "xml_parser"
                tokens_input   = 0
                tokens_output  = 0
                latency_ms     = 0
                extraction_src = "xml_parser"

            elif file_type == "pdf":
                fields, t_in, t_out, latency_ms = extract_from_pdf(file_bytes)
                model_name     = MODEL_ENDPOINT
                tokens_input   = t_in
                tokens_output  = t_out
                extraction_src = "maverick_vision"
                fields["confidence_score"]  = fields.get("confidence_score", 0.85)
                fields["extraction_status"] = "extracted"

            elif file_type in ("png", "jpg", "jpeg"):
                fields, t_in, t_out, latency_ms = extract_from_image(file_bytes, file_type)
                model_name     = MODEL_ENDPOINT
                tokens_input   = t_in
                tokens_output  = t_out
                extraction_src = "maverick_vision"
                fields["confidence_score"]  = fields.get("confidence_score", 0.85)
                fields["extraction_status"] = "extracted"

            else:
                raise ValueError(f"Unsupported extension: {file_type}")

            extraction_status, validation_errors = validate_extraction_fields(fields)
            fields["extraction_status"] = extraction_status
            if validation_errors:
                fields["validation_errors"] = validation_errors
                print(f"    ⚠ needs_review: {validation_errors}")

            sigs = fields.get("signatures", {})
            sigs = sigs if isinstance(sigs, dict) else {}

            extracted_rows.append({
                "extraction_id":               extraction_id,
                "case_id":                     CASE_ID,
                "attachment_id":               attachment_id,
                "doc_class":                   fields.get("doc_class"),
                "extraction_source":           extraction_src,
                "doc_number":                  fields.get("doc_number"),
                "doc_series":                  fields.get("doc_series"),
                "doc_type_code":               fields.get("doc_type_code"),
                "issue_date":                  fields.get("issue_date"),
                "supplier_ruc":                fields.get("supplier_ruc"),
                "supplier_name":               fields.get("supplier_name"),
                "customer_ruc":                fields.get("customer_ruc"),
                "customer_name":               fields.get("customer_name"),
                "currency":                    fields.get("currency"),
                "total_amount":                fields.get("total_amount"),
                "payment_days":                fields.get("payment_days"),
                "referenced_oc":               fields.get("referenced_oc"),
                "referenced_guia":             fields.get("referenced_guia"),
                "referenced_hes":              fields.get("referenced_hes"),
                "referenced_invoice":          fields.get("referenced_invoice"),
                "confidence_score":            fields.get("confidence_score"),
                "extraction_status":           fields.get("extraction_status", "extracted"),
                "model_name":                  model_name,
                "prompt_version":              PROMPT_VERSION if file_type in ("pdf", "png", "jpg", "jpeg") else None,
                "tokens_input":                tokens_input,
                "tokens_output":               tokens_output,
                "extracted_json":              json.dumps(fields),
                "signature_daniel_ortiz":  sigs.get("daniel_ortiz"),
                "signature_carlos_rojas": sigs.get("carlos_rojas"),
                "extracted_at":                datetime.now(timezone.utc),
            })
            write_model_audit(
                CONTROL, case_id=CASE_ID, attachment_id=attachment_id,
                model_name=model_name, prompt_version=PROMPT_VERSION if model_name != "xml_parser" else None,
                tokens_input=tokens_input, tokens_output=tokens_output, latency_ms=latency_ms,
                confidence_score=float(fields.get("confidence_score") or 0),
                extraction_ref=extraction_id, status=fields.get("extraction_status", "extracted")
            )
            print(f"    ✓ {fields.get('doc_class')}: {fields.get('doc_number')} [{fields.get('extraction_status')}]")

        except Exception as e:
            print(f"    ✗ Failed: {e}")
            write_model_audit(
                CONTROL, case_id=CASE_ID, attachment_id=attachment_id,
                model_name=MODEL_ENDPOINT if file_type in ("pdf", "png", "jpg", "jpeg") else "xml_parser",
                prompt_version=PROMPT_VERSION if file_type in ("pdf", "png", "jpg", "jpeg") else None,
                extraction_ref=extraction_id, status="failed",
                error_type=classify_error(e), error_message=str(e)
            )
            extracted_rows.append({
                "extraction_id":               extraction_id,
                "case_id":                     CASE_ID,
                "attachment_id":               attachment_id,
                "doc_class":                   None,
                "extraction_source":           "xml_parser" if file_type == "xml" else "maverick_vision",
                "doc_number":                  None,
                "doc_series":                  None,
                "doc_type_code":               None,
                "issue_date":                  None,
                "supplier_ruc":                None,
                "supplier_name":               None,
                "customer_ruc":                None,
                "customer_name":               None,
                "currency":                    None,
                "total_amount":                None,
                "payment_days":                None,
                "referenced_oc":               None,
                "referenced_guia":             None,
                "referenced_hes":              None,
                "referenced_invoice":          None,
                "confidence_score":            0.0,
                "extraction_status":           "failed",
                "model_name":                  MODEL_ENDPOINT if file_type in ("pdf", "png", "jpg", "jpeg") else "xml_parser",
                "prompt_version":              None,
                "tokens_input":                0,
                "tokens_output":               0,
                "extracted_json":              json.dumps({"error": str(e)}),
                "signature_daniel_ortiz":  None,
                "signature_carlos_rojas": None,
                "extracted_at":                datetime.now(timezone.utc),
            })

    # If all of them failed → notify
    successful = sum(1 for r in extracted_rows if r["extraction_status"] == "extracted")
    if len(extracted_rows) > 0 and successful == 0:
        pipeline_ok = False
        exit_reason = "all_extractions_failed"
        exit_status = "failed"
        log_control(
            CONTROL, stage="silver", sub_stage="extraction", status="failed",
            message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
            error_message="All document extractions failed",
            error_type="extraction",
            started_at=step_start
        )
        print("  ✗ All extractions failed — recorded for manual review")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 8. STEP 3 — Write to silver.documents_extracted
# ═══════════════════════════════════════════════════════
if pipeline_ok and extracted_rows:
    print(f"\n[STEP 3] Writing {len(extracted_rows)} rows to silver.documents_extracted...")

    schema = StructType([
        StructField("extraction_id",               StringType(),    False),
        StructField("case_id",                     StringType(),    False),
        StructField("attachment_id",               StringType(),    False),
        StructField("doc_class",                   StringType(),    True),
        StructField("extraction_source",           StringType(),    True),
        StructField("doc_number",                  StringType(),    True),
        StructField("doc_series",                  StringType(),    True),
        StructField("doc_type_code",               StringType(),    True),
        StructField("issue_date",                  StringType(),    True),
        StructField("supplier_ruc",                StringType(),    True),
        StructField("supplier_name",               StringType(),    True),
        StructField("customer_ruc",                StringType(),    True),
        StructField("customer_name",               StringType(),    True),
        StructField("currency",                    StringType(),    True),
        StructField("total_amount",                DoubleType(),    True),
        StructField("payment_days",                IntegerType(),   True),
        StructField("referenced_oc",               StringType(),    True),
        StructField("referenced_guia",             StringType(),    True),
        StructField("referenced_hes",              StringType(),    True),
        StructField("referenced_invoice",          StringType(),    True),
        StructField("confidence_score",            DoubleType(),    True),
        StructField("extraction_status",           StringType(),    True),
        StructField("model_name",                  StringType(),    True),
        StructField("prompt_version",              StringType(),    True),
        StructField("tokens_input",                IntegerType(),   True),
        StructField("tokens_output",               IntegerType(),   True),
        StructField("extracted_json",              StringType(),    True),
        StructField("signature_daniel_ortiz",  BooleanType(),   True),
        StructField("signature_carlos_rojas", BooleanType(),  True),
        StructField("extracted_at",                TimestampType(), False),
    ])

    extracted_df = spark.createDataFrame(extracted_rows, schema=schema)
    merge_dataframe(
        extracted_df,
        f"{SILVER}.documents_extracted",
        "t.case_id = s.case_id AND t.attachment_id = s.attachment_id AND coalesce(t.prompt_version, '') = coalesce(s.prompt_version, '')"
    )

    print("  ✓ Written/upsert")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 9. STEP 4 — Update status in bronze.attachments_raw
# ═══════════════════════════════════════════════════════
if pipeline_ok and extracted_rows and not requires_body_analysis:
    print("\n[STEP 4] Updating bronze.attachments_raw status...")
 
    for row in extracted_rows:
        if row["attachment_id"] == "email_body":
            continue
        new_status = "extracted" if row["extraction_status"] == "extracted" else "extraction_failed"
        spark.sql(f"""
            UPDATE {BRONZE}.attachments_raw
            SET extraction_status = '{new_status}'
            WHERE attachment_id = '{row["attachment_id"]}'
        """)
 
    print("  ✓ Updated")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# Failure monitoring — If it failed, try to write to pending_review
# ═══════════════════════════════════════════════════════
if not pipeline_ok:
    print("\n[PENDING_REVIEW] Recording in dashboard...")
    try:
        # Email context
        email_ctx = spark.sql(f"""
            SELECT subject, sender
            FROM {CATALOG}.bronze.emails_raw
            WHERE case_id = '{CASE_ID}' AND message_id = '{MESSAGE_ID}'
            LIMIT 1
        """).first()
        subj   = email_ctx["subject"] if email_ctx else None
        sender = email_ctx["sender"]  if email_ctx else REMITENTE

        # Try to recover document numbers already extracted
        known_docs = []
        try:
            known_docs = spark.sql(f"""
                SELECT doc_class, doc_number, referenced_oc, referenced_hes,
                       supplier_ruc, supplier_name
                FROM {SILVER}.documents_extracted
                WHERE case_id          = '{CASE_ID}'
                  AND extraction_status = 'extracted'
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
        sup_ruc   = next((d["supplier_ruc"]   for d in known_docs if d["supplier_ruc"]), None)
        sup_name  = next((d["supplier_name"]  for d in known_docs if d["supplier_name"]), None)

        case_type_known   = "OC" if oc_known else ("NC" if nc_known else None)
        case_number_known = oc_known or nc_known

        write_pending_review(
            case_type=case_type_known,
            case_type_number=case_number_known,
            supplier_ruc=sup_ruc,
            supplier_name=sup_name,
            final_status=exit_reason or "extraction_failed",
            failed_validations=[exit_reason] if exit_reason else [],
            missing_documents=[],
            source_stage="silver_extraction",
            email_subject=subj,
            email_sender=sender,
        )
    except Exception as ex:
        print(f"  [PENDING_REVIEW] Error: {ex}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 10. STEP 5 — Closing log
# ═══════════════════════════════════════════════════════
end_time = datetime.now(timezone.utc)
 
total_tokens_in  = sum(r["tokens_input"]  for r in extracted_rows) if extracted_rows else 0
total_tokens_out = sum(r["tokens_output"] for r in extracted_rows) if extracted_rows else 0
successful       = sum(1 for r in extracted_rows if r["extraction_status"] == "extracted") if extracted_rows else 0
failed_count     = len(extracted_rows) - successful if extracted_rows else 0
 
if pipeline_ok:
    log_control(
        CONTROL, stage="silver", sub_stage="extraction", status="success",
        message_id=MESSAGE_ID, case_id=CASE_ID, thread_id=CONVERSATION_ID,
        output_summary={
            "total_documents":        len(extracted_rows),
            "successful":             successful,
            "failed":                 failed_count,
            "requires_body_analysis": requires_body_analysis,
            "body_classification":    body_classification,
            "total_tokens_input":     total_tokens_in,
            "total_tokens_output":    total_tokens_out,
        },
        started_at=step_start,
        ended_at=end_time
    )
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_extraction", current_status="success",
        last_successful_stage="silver_extraction", is_reprocessable=True
    )
 
print(f"\n{'='*60}")
print(f"SILVER EXTRACTION COMPLETED")
print(f"  case_id:               {CASE_ID}")
print(f"  status:                {'success' if pipeline_ok else exit_status}")
print(f"  requires_body_analysis:{requires_body_analysis}")
if body_classification:
    print(f"  body_classification:   {body_classification}")
if extracted_rows:
    print(f"  documents:             {len(extracted_rows)} ({successful} ok, {failed_count} failed)")
    print(f"  tokens in:             {total_tokens_in}")
    print(f"  tokens out:            {total_tokens_out}")
if not pipeline_ok:
    upsert_case_state(
        CONTROL, case_id=CASE_ID, message_id=MESSAGE_ID, thread_id=CONVERSATION_ID,
        current_stage="silver_extraction", current_status=exit_status,
        error_code=exit_reason, is_reprocessable=True, retry_count=1
    )
    print(f"  exit_reason:           {exit_reason}")
print(f"  duration:              {(end_time - step_start).total_seconds():.1f}s")
print(f"{'='*60}")