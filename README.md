# Supplier Document Validation Agent (OCR + LLM on Databricks)

An AI agent that automates the **intake and validation of supplier billing documents** for a mining company (the fictional *Fabrikam*). Suppliers email their invoices and supporting documents. The agent then does the following:

1. Validates the attachments.
2. Extracts their content with an LLM, covering PDFs, scanned images and electronic UBL/XML invoices.
3. Cross-checks the documents against each other and against the ERP purchase orders.
4. Applies the accounts-payable business rules.
5. Tells the supplier what is missing or wrong.
6. Produces a daily Excel report for the treasury team.

It runs as a **Databricks job with a medallion design** (bronze → silver → gold), triggered by a Logic App for each incoming email. An Azure Bicep accelerator provisions the infrastructure.

> **Note:** this is an anonymized portfolio version of a real proof of concept. Company and person names, tax IDs, endpoints, identifiers and credentials were replaced with fictitious values. Placeholders such as `<REPLACE_SECRET>` mark where real configuration belongs.

---

## Highlights

- **End-to-end document pipeline.** Email and attachments are validated, consolidated into a single case file (PDF), extracted with an LLM, matched across documents, checked against business rules, and then trigger notifications and reports.
- **LLM extraction with guardrails:**
  - Prompts per document class (purchase/service order, delivery note, service entry sheet, credit note, electronic invoice).
  - Strict JSON parsing that strips markdown fences.
  - Validation of the extracted fields.
  - Every model call is recorded in `control.model_audit`, with its latency and token usage.
- **ERP integration.** Purchase and service order details come from Oracle Integration Cloud over OAuth2 client credentials, with token caching. A defensive wrapper keeps an ERP outage from being read as "PO not found".
- **Business rules engine in the gold layer:**
  - Matching of document numbers that tolerates prefixes and zero padding.
  - Required documents per case type.
  - Signature checks on purchase orders.
  - A list of suppliers exempt from purchase orders, kept in configuration.
- **Production-minded resilience:**
  - Errors are classified as business, transient or fatal.
  - Exponential retries.
  - Idempotent `MERGE` writes.
  - An append-only process log.
  - A master case state, so retries are safe.
- **Notification queue.** Emails to suppliers are queued in `gold.notifications_pending` and sent by a separate task, which can also run as a scheduled job. Sending is decoupled from processing.

---

## Architecture

```mermaid
flowchart TD
    E[Supplier email<br/>+ attachments] --> LA[Logic App<br/>trigger per email]
    LA --> B1

    subgraph Bronze
        B1[BronzeValidateDocuments<br/>formats, size, duplicates]
        B2[BronzeCreateConsolidated<br/>single case PDF]
    end

    subgraph Silver
        S1[SilverExtractDocuments<br/>LLM extraction · UBL/XML parsing]
        S2[SilverConsolidateCase<br/>cross-document matching]
    end

    subgraph Gold
        G1[GoldApplyBusinessRules<br/>approval / rejection]
        G2[GoldSendPendingNotifications<br/>supplier emails]
        G3[GoldExportExcelReport<br/>daily treasury report]
    end

    ERP[(Oracle Integration Cloud<br/>PO / SO details)]
    LLM[(LLM endpoint)]
    ADLS[(ADLS Gen2<br/>raw files · reports)]

    B1 --> B2 --> S1 --> S2 --> G1 --> G2
    G1 --> G3
    S1 <--> LLM
    S2 <--> ERP
    B1 & B2 & G3 <--> ADLS
```

### Data model (Unity Catalog)

| Schema | Tables |
|---|---|
| `bronze` | `emails_raw`, `attachments_raw`, `case_consolidated_documents` |
| `silver` | `documents_extracted`, `cases_consolidated` |
| `gold` | `cases`, `cases_pending_review`, `approved_documents_master`, `notifications_pending` |
| `control` | `threads`, `case_state`, `process_log`, `model_audit` |
| `config` | `document_rules`, `email_templates`, `oc_exempt_suppliers` |

---

## Components

| Folder | What it does |
|---|---|
| [`databricks-ocr-job/setup`](./databricks-ocr-job/setup) | Creates schemas and tables, and seeds the configuration |
| [`databricks-ocr-job/bronze`](./databricks-ocr-job/bronze) | Attachment validation, case-file consolidation, shared helpers (logging, retries, idempotency) |
| [`databricks-ocr-job/silver`](./databricks-ocr-job/silver) | LLM extraction per document and case-level consolidation |
| [`databricks-ocr-job/gold`](./databricks-ocr-job/gold) | Business rules, notification sending, Excel export |
| [`databricks-ocr-job/integrations`](./databricks-ocr-job/integrations) | Oracle Integration Cloud client |
| [`databricks-ocr-job/notifications`](./databricks-ocr-job/notifications) | Email templates and the call to the Logic App that sends them |
| [`iac-bicep`](./iac-bicep) | Bicep accelerator: Storage, Key Vault, Azure OpenAI / AI Foundry, App Service, Functions, ACR, Cosmos DB, Communication Services, Logic Apps and monitoring |

---

## Tech stack

**Data and AI:** Databricks (Jobs, Unity Catalog, Delta), PySpark, LLM extraction through a model serving endpoint, and UBL 2.1 XML parsing.

**Azure:** Data Lake Storage Gen2, Logic Apps, Communication Services, Key Vault, Azure OpenAI / AI Foundry and Application Insights.

**Integration:** Oracle Integration Cloud REST over OAuth2.

**Languages and tools:** Python, Bicep and Bash.

---

## Getting started

1. **Infrastructure.** Edit `iac-bicep/infra/params/dev.bicepparam`, then deploy:
   ```bash
   cd iac-bicep && ./deploy.sh && ./post-deploy.sh
   ```
2. **Workspace.** Import `databricks-ocr-job/` into the Databricks workspace, under `/Shared/...`. The notebooks reference each other with `%run`.
3. **Configuration.** Replace the placeholders (`<REPLACE_SECRET>`, `<ORACLE_CLIENT_ID>`, `<LOGIC_APP_HTTP_TRIGGER_URL>`, OIC hosts). Better still, move them to a Databricks secret scope backed by Key Vault.
4. **Schema.** Run `setup/setup_schemas_and_tables.py` once.
5. **Job.** Create a Databricks job with the tasks in this order:
   `BronzeValidateDocuments → BronzeCreateConsolidated → SilverExtractDocuments → SilverConsolidateCase → GoldApplyBusinessRules → GoldSendPendingNotifications / GoldExportExcelReport`.
   Point the Logic App's per-email trigger at it.

---

## Notes

- Some literals stay in Spanish on purpose. The source documents are in Spanish, so the extraction prompts look for Spanish labels and the Excel headers must match existing daily files.
- Credentials were hard-coded in the original PoC. Here they are placeholders. In a real deployment, use Key Vault-backed secret scopes.
