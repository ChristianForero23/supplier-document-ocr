# Databricks notebook source
CATALOG = "supplier_desk"

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 1. SCHEMAS
# ═══════════════════════════════════════════════════════
print("Creating schemas...")

for schema in ["bronze", "silver", "gold", "control", "config"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print(f"  ✓ {CATALOG}.{schema}")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2. CONTROL — THREADS
# ═══════════════════════════════════════════════════════
print("\nCreating control.threads...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.control.threads (
    thread_id           STRING      NOT NULL,
    first_message_id    STRING,
    first_received_at   TIMESTAMP,
    last_message_id     STRING,
    last_received_at    TIMESTAMP,
    message_count       INT,
    active_case_id      STRING,
    thread_status       STRING,
    closed_at           TIMESTAMP,
    closure_reason      STRING
)
USING DELTA
COMMENT 'Record of email threads and their current status'
""")
print("  ✓ control.threads")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 2.5 CONTROL — CASE_STATE
# ═══════════════════════════════════════════════════════
print("\nCreating control.case_state...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.control.case_state (
    case_id                 STRING      NOT NULL,
    message_id              STRING,
    thread_id               STRING,
    current_stage           STRING,
    current_status          STRING,
    last_successful_stage   STRING,
    retry_count             INT,
    is_reprocessable        BOOLEAN,
    error_code              STRING,
    error_message           STRING,
    created_at              TIMESTAMP,
    updated_at              TIMESTAMP
)
USING DELTA
COMMENT 'Master case state for retries, idempotency and operational recovery'
""")
print("  ✓ control.case_state")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 3. CONTROL — PROCESS_LOG
# ═══════════════════════════════════════════════════════
print("\nCreating control.process_log...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.control.process_log (
    log_id              STRING      NOT NULL,
    message_id          STRING,
    case_id             STRING,
    thread_id           STRING,
    stage               STRING      NOT NULL,
    sub_stage           STRING      NOT NULL,
    status              STRING      NOT NULL,
    attempt_number      INT,
    is_final_attempt    BOOLEAN,
    started_at          TIMESTAMP,
    ended_at            TIMESTAMP,
    duration_seconds    STRING,
    model_name          STRING,
    model_version       STRING,
    prompt_version      STRING,
    tokens_input        INT,
    tokens_output       INT,
    error_message       STRING,
    error_type          STRING,
    output_summary      STRING,
    job_run_id          STRING,
    notebook_path       STRING,
    user_or_service     STRING,
    inserted_at         TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Complete pipeline log — one row per stage/sub-stage per case'
""")
print("  ✓ control.process_log")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 4. CONTROL — MODEL_AUDIT
# ═══════════════════════════════════════════════════════
print("\nCreating control.model_audit...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.control.model_audit (
    audit_id            STRING      NOT NULL,
    case_id             STRING,
    attachment_id       STRING,
    model_name          STRING,
    model_version       STRING,
    prompt_version      STRING,
    prompt_hash         STRING,
    tokens_input        INT,
    tokens_output       INT,
    latency_ms          INT,
    confidence_score    DOUBLE,
    extraction_ref      STRING,
    status              STRING,
    error_type          STRING,
    error_message       STRING,
    created_at          TIMESTAMP
)
USING DELTA
COMMENT 'Traceability of every AI model call'
""")
print("  ✓ control.model_audit")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 5. BRONZE — EMAILS_RAW
# ═══════════════════════════════════════════════════════
print("\nCreating bronze.emails_raw...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.emails_raw (
    case_id                     STRING      NOT NULL,
    message_id                  STRING      NOT NULL,
    internet_message_id         STRING,
    thread_id                   STRING,
    in_reply_to                 STRING,
    sender                      STRING,
    subject                     STRING,
    body_preview                STRING,
    body                        STRING,
    received_at                 STRING,
    attachment_count            INT,
    valid_attachment_count      INT,
    invalid_attachment_count    INT,
    requires_body_analysis      BOOLEAN,
    scenario                    STRING,
    folder_path                 STRING,
    ingested_at                 TIMESTAMP
)
USING DELTA
COMMENT 'One record per received email — raw ingestion data'
""")
print("  ✓ bronze.emails_raw")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 6. BRONZE — ATTACHMENTS_RAW
# ═══════════════════════════════════════════════════════
print("\nCreating bronze.attachments_raw...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.attachments_raw (
    attachment_id       STRING      NOT NULL,
    case_id             STRING      NOT NULL,
    message_id          STRING,
    nombre              STRING,
    extension           STRING,
    tamano_bytes        BIGINT,
    is_valid            BOOLEAN,
    md5_hash            STRING,
    ruta_landing        STRING,
    ruta_bronze         STRING,
    error_reason        STRING,
    extraction_status   STRING,
    ingested_at         TIMESTAMP
)
USING DELTA
COMMENT 'One record per attachment — valid and invalid'
""")
print("  ✓ bronze.attachments_raw")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 7. BRONZE — CASE_CONSOLIDATED_DOCUMENTS
# ═══════════════════════════════════════════════════════
print("\nCreating bronze.case_consolidated_documents...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.case_consolidated_documents (
    consolidated_id         STRING      NOT NULL,
    case_id                 STRING      NOT NULL,
    message_id              STRING,
    thread_id               STRING,
    sender                  STRING,
    sender_sanitized        STRING,
    consolidated_pdf_name   STRING,
    consolidated_pdf_path   STRING,
    file_size_bytes         BIGINT,
    file_md5                STRING,
    pdf_source_count        INT,
    image_source_count      INT,
    total_source_count      INT,
    source_attachments_json STRING,
    status                  STRING,
    created_at              TIMESTAMP
)
USING DELTA
COMMENT 'One record per consolidated PDF generated per case'
""")
print("  ✓ bronze.case_consolidated_documents")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 8. SILVER — DOCUMENTS_EXTRACTED
# ═══════════════════════════════════════════════════════
print("\nCreating silver.documents_extracted...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.documents_extracted (
    extraction_id       STRING      NOT NULL,
    case_id             STRING      NOT NULL,
    attachment_id       STRING      NOT NULL,
    doc_class           STRING,
    extraction_source   STRING,
    doc_number          STRING,
    doc_series          STRING,
    doc_type_code       STRING,
    issue_date          STRING,
    supplier_ruc        STRING,
    supplier_name       STRING,
    customer_ruc        STRING,
    customer_name       STRING,
    currency            STRING,
    total_amount        DOUBLE,
    payment_days        INT,
    referenced_oc       STRING,
    referenced_guia     STRING,
    referenced_hes      STRING,
    referenced_invoice  STRING,
    confidence_score    DOUBLE,
    extraction_status   STRING,
    model_name          STRING,
    prompt_version      STRING,
    tokens_input        INT,
    tokens_output       INT,
    extracted_json      STRING,
    extracted_at        TIMESTAMP
)
USING DELTA
COMMENT 'One row per extracted attachment — XML parser or Maverick vision'
""")
print("  ✓ silver.documents_extracted")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 9. SILVER — CASES_CONSOLIDATED
# ═══════════════════════════════════════════════════════
print("\nCreating silver.cases_consolidated...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.cases_consolidated (
    case_id                 STRING          NOT NULL,
    thread_id               STRING,
    case_type               STRING,
    invoice_count           INT,
    credit_note_count       INT,
    has_oc_pdf              BOOLEAN,
    has_os_pdf              BOOLEAN,
    has_guia_pdf            BOOLEAN,
    has_hes_pdf             BOOLEAN,
    invoice_numbers         ARRAY<STRING>,
    credit_note_numbers     ARRAY<STRING>,
    supplier_ruc            STRING,
    supplier_name           STRING,
    currency                STRING,
    total_amount_sum        DOUBLE,
    payment_days            INT,
    doc_serie               STRING,
    doc_numero              STRING,
    doc_tipo_comprob        STRING,
    doc_issue_date          STRING,
    oc_number_from_pdf      STRING,
    os_number_from_pdf      STRING,
    oracle_flag_domiciliado STRING,
    oracle_tax_registration STRING,
    oracle_currency         STRING,
    oracle_document_status  STRING,
    oracle_queried_at       TIMESTAMP,
    oc_numbers_mentioned    ARRAY<STRING>,
    os_numbers_mentioned    ARRAY<STRING>,
    guia_numbers_mentioned  ARRAY<STRING>,
    hes_numbers_mentioned   ARRAY<STRING>,
    rn_customer_is_fabrikam    BOOLEAN,
    rn_currency_consistent  BOOLEAN,
    rn_supplier_consistent  BOOLEAN,
    rn_oc_matches           BOOLEAN,
    rn_guia_matches         BOOLEAN,
    rn_hes_present          BOOLEAN,
    rn_invoice_refs_exist   BOOLEAN,
    all_validations_passed  BOOLEAN,
    failed_validations      ARRAY<STRING>,
    missing_documents       ARRAY<STRING>,
    consolidated_at         TIMESTAMP
)
USING DELTA
COMMENT 'One row per case with aggregates and RN-07/08/09 validations'
""")
print("  ✓ silver.cases_consolidated")

# COMMAND ----------

print("\n✅ Silver setup complete")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 10. GOLD — CASES
# ═══════════════════════════════════════════════════════
print("\nCreating gold.cases...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.cases (
    case_id                STRING        NOT NULL,
    thread_id              STRING,
    message_id             STRING,

    case_type              STRING,
    case_type_number       STRING,

    final_status           STRING,

    supplier_ruc           STRING,
    supplier_name          STRING,

    currency               STRING,
    total_amount           DOUBLE,
    payment_days           INT,
    doc_serie              STRING,
    doc_numero             STRING,
    doc_tipo_comprob       STRING,
    doc_issue_date         STRING,

    invoice_numbers        ARRAY<STRING>,
    credit_note_number     STRING,
    oc_number              STRING,
    os_number              STRING,
    guia_number            STRING,
    hes_number             STRING,

    rejection_reason       STRING,
    missing_documents      ARRAY<STRING>,

    is_duplicate           BOOLEAN,
    duplicate_of_case_id   STRING,

    is_domiciliado         BOOLEAN,
    requires_notification  BOOLEAN,
    notification_template  STRING,

    processed_at           TIMESTAMP
)
USING DELTA
COMMENT 'Final status per business case — one row per Gold run'
""")
print("  ✓ gold.cases")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 11. GOLD — NOTIFICATIONS_PENDING
# ═══════════════════════════════════════════════════════
print("\nCreating gold.notifications_pending...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.notifications_pending (
    notification_id      STRING       NOT NULL,
    case_id              STRING       NOT NULL,
    thread_id            STRING,
    original_message_id  STRING,
    supplier_ruc         STRING,
    template             STRING       NOT NULL,
    payload              STRING,
    status               STRING       NOT NULL,
    attempt_count        INT,
    last_attempt_at      TIMESTAMP,
    next_retry_at        TIMESTAMP,
    error_message        STRING,
    created_at           TIMESTAMP    NOT NULL,
    sent_at              TIMESTAMP
)
USING DELTA
COMMENT 'Notification queue for the reply Logic App'
""")
print("  ✓ gold.notifications_pending")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 12. GOLD — APPROVED_DOCUMENTS_MASTER
# ═══════════════════════════════════════════════════════
print("\nCreating gold.approved_documents_master...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.approved_documents_master (
    doc_key            STRING       NOT NULL,
    doc_type           STRING       NOT NULL,
    doc_number         STRING       NOT NULL,
    ruc                STRING       NOT NULL,
    case_id_original   STRING       NOT NULL,
    approved_at        TIMESTAMP    NOT NULL
)
USING DELTA
COMMENT 'Approved documents — for idempotency Rule 2'
""")
print("  ✓ gold.approved_documents_master")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 13. GOLD — CASES_PENDING_REVIEW
# ═══════════════════════════════════════════════════════
print("\nCreating gold.cases_pending_review...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.cases_pending_review (
    review_id           STRING        NOT NULL,
    case_id             STRING        NOT NULL,
    thread_id           STRING,
    case_type           STRING,
    case_type_number    STRING,
    supplier_ruc        STRING,
    supplier_name       STRING,
    final_status        STRING,
    failed_validations  ARRAY<STRING>,
    missing_documents   ARRAY<STRING>,
    source_stage        STRING,
    review_status       STRING,
    assigned_to         STRING,
    resolution_notes    STRING,
    created_at          TIMESTAMP     NOT NULL,
    updated_at          TIMESTAMP     NOT NULL
)
USING DELTA
COMMENT 'Cases sent to manual review from Silver or Gold'
""")
print("  ✓ gold.cases_pending_review")

# COMMAND ----------

print("\n✅ Gold setup complete")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 14. CONFIG — DOCUMENT_RULES
# ═══════════════════════════════════════════════════════
print("\nCreating config.document_rules...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.config.document_rules (
    doc_type            STRING      NOT NULL,
    required_fields     ARRAY<STRING>,
    optional_fields     ARRAY<STRING>,
    validation_rules    STRING,
    updated_at          TIMESTAMP
)
USING DELTA
COMMENT 'Editable business rules per document type'
""")
print("  ✓ config.document_rules")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 15. CONFIG — EMAIL_TEMPLATES
# ═══════════════════════════════════════════════════════
print("\nCreating config.email_templates...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.config.email_templates (
    template_id         STRING      NOT NULL,
    template_name       STRING,
    subject             STRING,
    body_html           STRING,
    updated_at          TIMESTAMP
)
USING DELTA
COMMENT 'Email templates for supplier notifications'
""")
print("  ✓ config.email_templates")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 15.5 CONFIG — OC_EXEMPT_SUPPLIERS
# ═══════════════════════════════════════════════════════
print("\nCreating config.oc_exempt_suppliers...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.config.oc_exempt_suppliers (
    supplier_ruc     STRING      NOT NULL,
    supplier_name    STRING,
    is_active        BOOLEAN     NOT NULL,
    valid_from       DATE,
    valid_to         DATE,
    reason           STRING,
    updated_by       STRING,
    updated_at       TIMESTAMP
)
USING DELTA
COMMENT 'Suppliers exempt from purchase orders, configured outside the code'
""")

# Idempotent initial seed for the PoC
spark.sql(f"""
MERGE INTO {CATALOG}.config.oc_exempt_suppliers AS t
USING (
    SELECT * FROM VALUES
        ('20000000015',  'SUPPLIER 14 S.A.C.'),
        ('20000000002', 'SUPPLIER 01 S.A.C.'),
        ('20000000003', 'SUPPLIER 02 S.A.C.'),
        ('20000000004', 'SUPPLIER 03 S.A.C.'),
        ('20000000005', 'SUPPLIER 04 S.A.C.'),
        ('20000000006', 'SUPPLIER 05 S.A.C.'),
        ('20000000007', 'SUPPLIER 06 S.A.C.'),
        ('20000000008', 'SUPPLIER 07 S.A.C.'),
        ('20000000009', 'SUPPLIER 08 S.A.C.'),
        ('20000000010', 'SUPPLIER 09 S.A.C.'),
        ('20000000011', 'SUPPLIER 10 S.A.C.'),
        ('10000000001', 'PROVEEDOR PERSONA NATURAL UNO'),
        ('10000000002', 'PROVEEDOR PERSONA NATURAL DOS'),
        ('20000000012', 'SUPPLIER 11 S.A.C.'),
        ('20000000013', 'SUPPLIER 12 S.A.C.'),
        ('20000000014', 'SUPPLIER 13 S.A.C.')
    AS s(supplier_ruc, supplier_name)
) AS s
ON t.supplier_ruc = s.supplier_ruc
WHEN MATCHED THEN UPDATE SET
    t.supplier_name = s.supplier_name,
    t.is_active = true,
    t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
    supplier_ruc, supplier_name, is_active, valid_from, valid_to, reason, updated_by, updated_at
) VALUES (
    s.supplier_ruc, s.supplier_name, true, current_date(), NULL, 'seed_poc', 'setup', current_timestamp()
)
""")
print("  ✓ config.oc_exempt_suppliers")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# 16. FINAL VERIFICATION
# ═══════════════════════════════════════════════════════
print("\n" + "="*60)
print("FINAL VERIFICATION")
print("="*60)

for schema in ["bronze", "silver", "gold", "control", "config"]:
    tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
    print(f"\n{CATALOG}.{schema} ({len(tables)} tables):")
    for t in tables:
        print(f"  ✓ {t['tableName']}")

print("\n✅ Setup completed")

# COMMAND ----------

# ═══════════════════════════════════════════════════════
# DEFENSIVE MIGRATIONS FOR ALREADY-CREATED ENVIRONMENTS
# ═══════════════════════════════════════════════════════
# The columns may already exist in some environments, so each one runs individually and the expected error is ignored.
for ddl in [
    f"ALTER TABLE {CATALOG}.silver.cases_consolidated ADD COLUMNS (os_numbers_mentioned ARRAY<STRING>)",
    f"ALTER TABLE {CATALOG}.silver.cases_consolidated ADD COLUMNS (oracle_flag_domiciliado STRING, oracle_tax_registration STRING, oracle_currency STRING, oracle_document_status STRING, oracle_queried_at TIMESTAMP)",
    f"ALTER TABLE {CATALOG}.silver.documents_extracted ADD COLUMNS (signature_daniel_ortiz BOOLEAN, signature_carlos_rojas BOOLEAN)",
    f"ALTER TABLE {CATALOG}.silver.cases_consolidated ADD COLUMNS (rn_signatures_oc BOOLEAN, rn_signatures_os BOOLEAN, nc_number_from_pdf STRING)",
    f"ALTER TABLE {CATALOG}.silver.cases_consolidated ADD COLUMNS (customers ARRAY<STRING>, sig_daniel_oc BOOLEAN, sig_carlos_oc BOOLEAN, sig_daniel_os BOOLEAN, sig_carlos_os BOOLEAN, oracle_receipt_numbers ARRAY<STRING>, oracle_bills_of_lading ARRAY<STRING>)",
    f"ALTER TABLE {CATALOG}.silver.cases_consolidated ADD COLUMNS (is_oc_exempt BOOLEAN)",
    f"ALTER TABLE {CATALOG}.gold.cases ADD COLUMNS (failed_validations ARRAY<STRING>)",
    f"ALTER TABLE {CATALOG}.control.model_audit ADD COLUMNS (status STRING, error_type STRING, error_message STRING)",
    f"ALTER TABLE {CATALOG}.gold.notifications_pending ADD COLUMNS (attempt_count INT, last_attempt_at TIMESTAMP, next_retry_at TIMESTAMP, error_message STRING)",
]:
    try:
        spark.sql(ddl)
    except Exception as e:
        print(f"[INFO] DDL skipped or already applied: {e}")