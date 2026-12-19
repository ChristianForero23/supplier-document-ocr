// =============================================================================
// MODULE: Storage Account + Blob Container
// =============================================================================
// This module creates an Azure storage account. It supports two modes:
// 'StorageV2' is the modern Azure Storage account type.
// It supports Blobs, Files, Queues, Tables and ADLS Gen2.
//
// Security properties:
//   isHnsEnabled          : true  → enables ADLS Gen2; without it, classic Blob Storage is used.
//   minimumTlsVersion     : TLS1_2 → requires TLS 1.2 or higher.
//   allowBlobPublicAccess : false → prevents public access to containers by default.
//
// SKU 'Standard_LRS' (Locally Redundant Storage):
//   Keeps 3 copies in the same datacenter.
//   It is the cheapest option; for more resilience use ZRS or GRS.
// =============================================================================
targetScope = 'resourceGroup'
param storageAccountName string
param location string
param tags object
param containerNames array

@description('Enables ADLS Gen2 (Hierarchical Namespace). true = Data Lake. false = classic Blob Storage (required by AI Foundry Hub).')
param isHnsEnabled bool = true

resource sa 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  tags: tags
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: isHnsEnabled   // true = ADLS Gen2 (Data Lake) | false = classic Blob Storage
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false // no container can be accessed publicly
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: sa
  name: 'default'
}

// --- Blob Container -----------------------------------------------------------
// A container organizes blobs inside the Blob Service.
// It is equivalent to a root directory or an S3 "bucket".
//
// In Data Lake architectures, it is usually split into zones:
//   'landing' — raw source data
//   'bronze'  — ingested, untransformed data
//   'silver'  — cleaned and normalized data
//   'gold'    — consumption-ready data
resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [for name in containerNames: {
  parent: blobService
  name: name
  properties: {
    publicAccess: 'None'
  }
}]

output storageAccountId string = sa.id
