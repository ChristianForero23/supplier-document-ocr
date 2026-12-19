// =============================================================================
// MODULE: Azure AI Document Intelligence (formerly Form Recognizer)
// =============================================================================
// Azure AI Document Intelligence extracts text, structure and data from
// documents (PDFs, images and forms) with prebuilt
// and custom models.
//
// USE CASES:
//   - Invoices, receipts, contracts and forms.
//   - OCR and structured digitization.
//   - Identity validation with documents.
//   - Document ingestion for RAG solutions.
//
// PREBUILT MODELS:
//   - prebuilt-invoice    → invoices
//   - prebuilt-receipt    → receipts
//   - prebuilt-idDocument → identity documents
//   - prebuilt-layout     → tables, paragraphs and columns
//   - prebuilt-read       → advanced OCR
//   - prebuilt-contract   → contracts
//
// RESOURCE TYPE:
//   Microsoft.CognitiveServices/accounts with kind: 'FormRecognizer'.
//   'FormRecognizer' is the technical name; the product has been called
//   'Document Intelligence' since 2023.
//
// SKUs:
//   F0: free, 500 pages/month, 1 concurrent transaction.
//       Only 1 F0 resource per type and subscription.
//   S0: pay-as-you-go, no page limit, up to 15 transactions.
//       Recommended for dev/poc and production.
//
// ENDPOINT AND AUTHENTICATION:
//   Endpoint: https://<name>.cognitiveservices.azure.com/
//   Authentication: API key (dev/poc) or Managed Identity with the
//   'Cognitive Services User' role (recommended in production).
// =============================================================================
targetScope = 'resourceGroup'
param accountName string
param location string
param tags object

@description('Service SKU. F0 = Free (500 pages/month, 1 account per subscription). S0 = Standard (pay-per-use, recommended for dev/poc and prod).')
@allowed(['F0', 'S0'])
param skuName string = 'S0'

resource docIntelligence 'Microsoft.CognitiveServices/accounts@2023-10-01-preview' = {
  name: accountName
  location: location
  kind: 'FormRecognizer'
  tags: tags
  sku: {
    name: skuName
  }
  properties: {
    publicNetworkAccess: 'Enabled'
    disableLocalAuth: false
  }
}

output accountId string   = docIntelligence.id
output accountName string = docIntelligence.name
output endpoint string    = docIntelligence.properties.endpoint
