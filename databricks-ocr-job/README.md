# databricks-ocr-job

Databricks notebooks for the supplier document validation pipeline. See the [repository README](../README.md) for the architecture and data model.

## Notebooks

| Order | Notebook | Purpose |
|---|---|---|
| 0 | `setup/setup_schemas_and_tables.py` | One-time creation of the `bronze`, `silver`, `gold`, `control` and `config` schemas and tables, plus the configuration seed |
| 1 | `bronze/BronzeValidateDocuments.py` | Receives the Logic App parameters (one email = one case). Validates the attachments by format, size and duplicates, then registers the email and attachments |
| 2 | `bronze/BronzeCreateConsolidated.py` | Merges the valid attachments into a single case PDF in ADLS |
| 3 | `silver/SilverExtractDocuments.py` | Extracts each document with the LLM endpoint and parses electronic invoices (UBL/XML). Writes to `silver.documents_extracted` and records each call in `control.model_audit` |
| 4 | `silver/SilverConsolidateCase.py` | Builds the case view across documents and fetches PO/SO details from the ERP |
| 5 | `gold/GoldApplyBusinessRules.py` | Approves the case or lists its failed validations, and queues the supplier notifications |
| 6a | `gold/GoldSendPendingNotifications.py` | Sends the queued emails. It runs as the next task of a case, or as its own scheduled job |
| 6b | `gold/GoldExportExcelReport.py` | Appends the case to the daily treasury Excel report in ADLS |

Shared modules: `bronze/helpers.py` (logging, retries, idempotent MERGE, case state, notification queue), `integrations/oracle_api.py` and `notifications/notify.py`. The notebooks load them with `%run`, so keep the folder structure when importing into the workspace.

## Configuration

Replace the placeholders before running: `<REPLACE_SECRET>`, `<ORACLE_CLIENT_ID>`, `<LOGIC_APP_HTTP_TRIGGER_URL>`, the Oracle Integration Cloud hosts and the storage and model endpoint names. In a real deployment, read them from a Key Vault-backed Databricks secret scope.
