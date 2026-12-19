// =============================================================================
// MODULE: Azure Key Vault
// =============================================================================
// Key Vault manages secrets, keys and certificates in Azure.
// In this architecture it plays two roles:
//
//   1. AI FOUNDRY HUB DEPENDENCY:
//      AI Foundry Hub uses Key Vault to store the keys of linked
//      services (OpenAI, Storage, Search, etc.). Without Key Vault,
//      the Hub cannot be created.
//
//   2. SECRET STORE FOR THE APPS:
//      Applications (Web App, Function App) can store secrets here,
//      such as API keys, connection strings and passwords,
//      avoiding plain-text App Settings.
//      Reference: '@Microsoft.KeyVault(secretUri=...)'.
// =============================================================================
targetScope = 'resourceGroup'
param keyVaultName string  
param location string
param tags object

@description('Retention days for deleted secrets before they are permanently purged. Min: 7, Max: 90.')
@minValue(7)
@maxValue(90)
param softDeleteRetentionInDays int = 7

resource kv 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: true     
    enableSoftDelete: true            
    softDeleteRetentionInDays: softDeleteRetentionInDays
  }
}

output keyVaultId string = kv.id
output keyVaultUri string = kv.properties.vaultUri
output keyVaultName string = kv.name
