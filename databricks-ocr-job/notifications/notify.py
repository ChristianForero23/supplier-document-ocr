# Databricks notebook source
# Databricks notebook source
# ═══════════════════════════════════════════════════════
# NOTIFICATIONS MODULE
# ═══════════════════════════════════════════════════════

import httpx
import json
from datetime import datetime, timezone

NOTIFY_LOGIC_APP_URL = "<LOGIC_APP_HTTP_TRIGGER_URL>"

NOTIFICATION_TEMPLATES = {

    "missing_documents": {
        "subject": "RE: Pending documentation required to process your request",
        "body": """Dear supplier,

We have received and reviewed your documentation{doc_ref}. To continue with the approval process, we need you to send us the following documents:

{missing_documents_list}

Please reply to this email attaching the documents listed above.

Regards,
Accounts Payable Team
Minera Fabrikam Norte S.A."""
    },

    "validation_failed": {
        "subject": "RE: Submitted documentation requires corrections",
        "body": """Dear supplier,

We have reviewed the documents received{doc_ref} and found the following issues that require your attention:

{failed_validations_list}

Please review and correct the issues listed above and resend the documentation.

If you have any questions, please contact your assigned contract administrator.

Regards,
Accounts Payable Team
Minera Fabrikam Norte S.A."""
    },

    "oc_not_found": {
        "subject": "RE: We could not identify your Purchase Order",
        "body": """Dear supplier,

We have received your documentation{doc_ref}; however, we could not find the referenced Purchase or Service Order in our system.

Please verify that:
- The Purchase or Service Order number is correct
- The Order is valid and active in our system

If you believe there is an error, please contact your assigned contract administrator.

Regards,
Accounts Payable Team
Minera Fabrikam Norte S.A."""
    },

    "payment_inquiry": {
        "subject": "RE: Payment inquiry",
        "body": """Dear supplier,

We have received your payment-related inquiry.

So that we can assist you properly, please direct it to the Treasury department:

tesoreria1@example.com
tesoreria2@example.com

Our Treasury team will be happy to assist you.

Regards,
Accounts Payable Team
Minera Fabrikam Norte S.A."""
    },

    "quote_request": {
        "subject": "RE: Quote request",
        "body": """Dear supplier,

We have received your quote request.

To handle your request, please direct it to the Treasury department:

tesoreria1@example.com
tesoreria2@example.com

Regards,
Accounts Payable Team
Minera Fabrikam Norte S.A."""
    },
}

MISSING_DOC_LABELS = {
    "purchase_order_pdf":        "- Purchase Order (OC) PDF",
    "despatch_note_pdf":         "- Despatch Note (Guía de Remisión) PDF",
    "hes_pdf":                   "- Service Acceptance Sheet (HES) number",
    "service_order_pdf":         "- Service Order (OS) PDF",
    "invoice_xml":               "- Electronic invoice XML file (.xml)",
    "invoice_pdf":               "- Invoice PDF",
    "purchase_order_pdf_signed": "- Purchase Order PDF signed by Daniel Ortiz Vega and Carlos Rojas Pérez",
    "service_order_pdf_signed":  "- Service Order PDF signed by Daniel Ortiz Vega and Carlos Rojas Pérez",
    "credit_note_pdf":           "- Credit Note PDF",
}

VALIDATION_LABELS = {
    "customer_is_not_fabrikam":                   "The document is not addressed to Minera Fabrikam Norte S.A. (RUC 20000000001)",
    "inconsistent_currency":                   "The invoices use different currencies",
    "inconsistent_supplier":                   "The documents belong to different suppliers",
    "missing_oc_pdf":                          "The Purchase Order PDF was not attached",
    "missing_guia_pdf":                        "The Despatch Note (Guía de Remisión) PDF was not attached",
    "missing_hes":                             "The Service Acceptance Sheet (HES) number was neither attached nor provided",
    "missing_os_pdf":                          "The Service Order PDF was not attached",
    "oc_mismatch":                             "The Purchase Order number on the invoice does not match the attached PO PDF",
    "os_mismatch":                             "The Service Order number on the invoice does not match the attached SO PDF",
    "guia_mismatch":                           "The despatch note number on the invoice does not match the attached despatch note PDF",
    "no_xml_to_validate_oc":                   "The invoice XML file was not received, so the Purchase Order could not be validated",
    "no_xml_to_validate_guia":                 "The invoice XML file was not received, so the Despatch Note could not be validated",
    "no_xml_to_validate_os":                   "The invoice XML file was not received, so the Service Order could not be validated",
    "no_xml_to_validate_hes":                  "The invoice XML file was not received, so the HES could not be validated",
    "oc_not_found_in_oracle":                  "The referenced Purchase or Service Order does not exist in our system. Please verify the number",
    "oc_ruc_mismatch":                         "The RUC on the invoice does not match the supplier associated with the Purchase Order",
    "oc_currency_mismatch":                    "The invoice currency does not match the Purchase Order currency",
    "os_currency_mismatch":                    "The invoice currency does not match the Service Order currency",
    "nc_pdf_mismatch":                         "The Credit Note number in the XML file does not match the attached PDF",
    "missing_credit_note_pdf":                 "The Credit Note PDF was not attached",
    "missing_credit_note_xml":                 "The Credit Note XML file was not received",
    "missing_signature_daniel_ortiz_oc":   "The Purchase Order is missing Daniel Ortiz Vega's signature. Please send an updated PO",
    "missing_signature_carlos_rojas_oc": "The Purchase Order is missing Carlos Rojas Pérez's signature. Please send an updated PO",
    "missing_signature_daniel_ortiz_os":   "The Service Order is missing Daniel Ortiz Vega's signature. Please send an updated SO",
    "missing_signature_carlos_rojas_os": "The Service Order is missing Carlos Rojas Pérez's signature. Please send an updated SO",
    "hes_not_in_oracle_receipts":              "The HES number provided is not registered in our system for this Service Order",
    "guia_not_in_oracle_bol":                  "The Despatch Note number does not match any shipment registered for this Purchase Order",
}


def build_notification_body(template: str, payload: dict) -> dict:
    tmpl = NOTIFICATION_TEMPLATES.get(template)
    if not tmpl:
        raise ValueError(f"Unknown template: {template}")

    missing_docs = payload.get("missing_documents") or []
    missing_documents_list = "\n".join(
        MISSING_DOC_LABELS.get(d, f"- {d}") for d in missing_docs
    ) or "- Documents not specified"

    failed = payload.get("failed_validations") or []
    failed_validations_list = "\n".join(
        f"- {VALIDATION_LABELS.get(v.split(':')[0].strip(), v)}"
        for v in failed
    ) or "- Validations not specified"

    # ── Document reference so the supplier can tell which document the email refers to ──
    doc_parts = []
    if payload.get("factura"):
        doc_parts.append(f"invoice {payload['factura']}")
    if payload.get("oc_number"):
        doc_parts.append(f"OC {payload['oc_number']}")
    if payload.get("os_number"):
        doc_parts.append(f"OS {payload['os_number']}")
    if payload.get("nc_number"):
        doc_parts.append(f"NC {payload['nc_number']}")
    if payload.get("guia_number"):
        doc_parts.append(f"Despatch Note {payload['guia_number']}")
    if payload.get("hes_number"):
        doc_parts.append(f"HES {payload['hes_number']}")

    doc_ref = f" for {', '.join(doc_parts)}" if doc_parts else ""

    subject = tmpl["subject"]
    body    = tmpl["body"].format(
        missing_documents_list=missing_documents_list,
        failed_validations_list=failed_validations_list,
        doc_ref=doc_ref,
    )

    return {"subject": subject, "body": body}


def notify_provider(
    case_id:             str,
    original_message_id: str,
    remitente:           str,
    template:            str,
    payload:             dict,
    dry_run:             bool = False,
) -> bool:
    try:
        message = build_notification_body(template, payload)

        print(f"\n  [NOTIFY] template:  {template}")
        print(f"  [NOTIFY] to:        {remitente}")
        print(f"  [NOTIFY] subject:   {message['subject']}")

        if dry_run:
            print(f"  [NOTIFY] *** DRY RUN — Logic App not called ***")
            for line in message["body"].split("\n"):
                print(f"    {line}")
            return True

        response = httpx.post(
            NOTIFY_LOGIC_APP_URL,
            json={
                "original_message_id": original_message_id,
                "to":                  remitente,
                "subject":             message["subject"],
                "body":                message["body"],
                "case_id":             case_id,
                "template":            template,
            },
            timeout=30
        )
        response.raise_for_status()
        print(f"  [NOTIFY] ✓ Sent (HTTP {response.status_code})")
        return True

    except Exception as e:
        print(f"  [NOTIFY] ✗ Failed: {e}")
        return False